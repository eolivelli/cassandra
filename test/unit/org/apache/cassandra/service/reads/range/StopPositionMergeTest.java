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

package org.apache.cassandra.service.reads.range;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiPredicate;

import javax.annotation.Nullable;

import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.AbstractReadCommandBuilder;
import org.apache.cassandra.db.BufferDecoratedKey;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.MultiRangeReadCommand;
import org.apache.cassandra.db.MultiRangeReadResponse;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadResponse;
import org.apache.cassandra.db.RepairedDataInfo;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.partitions.AbstractUnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.ImmutableBTreePartition;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterators;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.ReadAbortException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadSizeAbortException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.exceptions.TombstoneAbortException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexReadRequest;
import org.apache.cassandra.index.IndexReadResult;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.index.StubIndex;
import org.apache.cassandra.index.StubIndexGroup;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.EndpointsForRange;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.metrics.ClientRangeRequestMetrics;
import org.apache.cassandra.metrics.ClientRequestsMetricsProvider;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.ParamType;
import org.apache.cassandra.net.RequestCallbacks;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.reads.thresholds.CoordinatorWarnings;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.FBUtilities;

import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_RANDOM_SEED;
import static org.apache.cassandra.service.reads.range.RowReservation.FLOOR;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * The merge of a range read with stop positions through the messaging of the coordinator: simulated replicas behind
 * the outbound sink answer its multi-range reads, and the point reads of replica filtering protection, from versions
 * of the rows that differ between them, and a correct read is computed from the versions of the contacted places.
 */
public class StopPositionMergeTest extends CQLTester
{
    private static final ExecutorService network = Executors.newFixedThreadPool(4);
    private static final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
    private static final int MATCH = 0;

    private ColumnFamilyStore cfs;
    private ColumnMetadata column;

    @BeforeClass
    public static void startNativeTransport()
    {
        requireNetwork();
    }

    @AfterClass
    public static void stopNetwork()
    {
        timer.shutdownNow();
        network.shutdownNow();
    }

    @Before
    public void createIndexedTable()
    {
        MergeIndex.space = null;
        MergeIndex.results.clear();
        MergeIndex.retries = false;
        MergeIndex.strict = false;
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, p blob)");
        createIndex(String.format("CREATE CUSTOM INDEX ON %%s(v) USING '%s'", MergeIndex.class.getName()));
        cfs = getCurrentColumnFamilyStore();
        column = cfs.metadata().getColumn(ByteBufferUtil.bytes("v"));
    }

    /**
     * Random rings, consistency levels, versions that match or not, deletions, missed writes, rows larger than the
     * floor or than the space, early stops, stops between keys, limits and pages from a key: the read returns what a
     * correct read returns, its reservation stays within its bound, and nothing stays reserved.
     */
    @Test
    public void randomizedMergeMatchesTheOracle() throws Throwable
    {
        long seed = TEST_RANDOM_SEED.getLong(System.nanoTime());
        logger.info("Seed {}: -D{}={} reproduces the data", seed, TEST_RANDOM_SEED.getKey(), seed);
        Random random = new Random(seed);
        for (int run = 0; run < 150; run++)
        {
            Random data = new Random(random.nextLong());
            Sim sim = new Sim(data, 1 + data.nextInt(6), data.nextBoolean() ? 1 : (data.nextBoolean() ? 4 : 16),
                              1 + data.nextInt(3), randomLevel(data));
            int versions = 1 + data.nextInt(3);
            boolean deletes = data.nextBoolean();
            double missing = data.nextBoolean() ? 0 : 0.3;
            int largeRows = data.nextInt(3);
            sim.fill(20 + data.nextInt(400), versions, deletes, missing, largeRows);
            sim.earlyStop = data.nextBoolean() ? 0 : 0.2;
            sim.stopBetween = data.nextBoolean();
            sim.stopAtMaxToken = data.nextBoolean();
            long[] spaces = { FLOOR, 2 * FLOOR, 8 * FLOOR, 1 << 30 };
            Space space = new Space(spaces[data.nextInt(spaces.length)]);
            int limit = data.nextInt(3) == 0 ? Integer.MAX_VALUE : 1 + data.nextInt(60);
            List<ReplicaPlan.ForRangeRead> plans = sim.plans;
            if (data.nextInt(3) == 0)
                plans = sim.plansAfter(sim.keys.get(data.nextInt(sim.keys.size())));
            if (plans.isEmpty())
                continue;
            String context = "seed " + seed + ", run " + run + ", " + sim + ", versions " + versions + ", deletes "
                             + deletes + ", missing " + missing + ", large rows " + largeRows + ", space " + space.size
                             + ", limit " + limit;
            sim.readAndCheck(space, plans, limit, context);
        }
    }

    private static ConsistencyLevel randomLevel(Random random)
    {
        ConsistencyLevel[] levels = { ConsistencyLevel.ONE, ConsistencyLevel.QUORUM, ConsistencyLevel.ALL };
        return levels[random.nextInt(levels.length)];
    }

    /**
     * A place holds an old version that matches, the other a newer one that does not; the second place has no rows to
     * answer: the read asks it about the row and does not return it.
     */
    @Test
    public void staleMatchAtQuorumIsNotReturned() throws Throwable
    {
        Sim sim = new Sim(new Random(1), 2, 1, 2, ConsistencyLevel.QUORUM);
        DecoratedKey key = sim.key(7);
        PartitionUpdate old = sim.row(key, 10, MATCH, 100);
        sim.put(0, key, old);
        sim.put(1, key, old, sim.row(key, 20, MATCH + 1, 100));
        assertEquals(Collections.emptyList(), sim.readAndCheck(new Space(1 << 30), sim.plans, Integer.MAX_VALUE,
                                                               "stale match"));
        assertEquals(1, sim.pointReads.get());
    }

    /**
     * The same, with a row that matches on both places: the read returns only that one.
     */
    @Test
    public void staleMatchAtQuorumIsNotReturnedNextToAMatch() throws Throwable
    {
        Sim sim = new Sim(new Random(1), 2, 1, 2, ConsistencyLevel.QUORUM);
        DecoratedKey key = sim.key(7);
        PartitionUpdate old = sim.row(key, 10, MATCH, 100);
        sim.put(0, key, old);
        sim.put(1, key, old, sim.row(key, 20, MATCH + 1, 100));
        DecoratedKey other = sim.key(8);
        PartitionUpdate match = sim.row(other, 10, MATCH, 100);
        sim.put(0, other, match);
        sim.put(1, other, match);
        assertEquals(Collections.singletonList(other),
                     sim.readAndCheck(new Space(1 << 30), sim.plans, Integer.MAX_VALUE, "stale match next to a match"));
    }

    /**
     * A client whose index read finds the row space of its coordinator full in the first round gets an overloaded error,
     * which a driver retries on another coordinator when the statement is marked idempotent, naming the space, and not a
     * read failure. It counts as unavailable.
     */
    @Test
    public void fullRowSpaceOfTheCoordinatorIsAnOverloadedError() throws Throwable
    {
        execute("INSERT INTO %s (k, v) VALUES (1, 1)");
        MergeIndex.space = new Space(FLOOR - 1);
        ClientRangeRequestMetrics metrics = ClientRequestsMetricsProvider.instance.metrics(KEYSPACE).rangeMetrics;
        long failures = metrics.failures.getCount();
        long unavailables = metrics.unavailables.getCount();
        assertThatThrownBy(() -> executeNet("SELECT k FROM %s WHERE v = 1"))
        .isInstanceOf(com.datastax.driver.core.exceptions.OverloadedException.class)
        .hasMessageContaining("test_row_space");
        assertEquals(failures, metrics.failures.getCount());
        assertEquals(unavailables + 1, metrics.unavailables.getCount());
        assertEquals(0, ((Space) MergeIndex.space).total);
    }

    /**
     * A round after the first whose floor is not free fails the read as overloaded, since requests of the statement were
     * already sent; nothing stays reserved.
     */
    @Test
    public void laterRoundWithoutRowSpaceIsAReadFailure()
    {
        Sim sim = new Sim(new Random(9), 2, 2, 1, ConsistencyLevel.ONE);
        sim.fill(50, 1, false, 0, 0);
        Space space = new Space(1 << 30);
        ClientRangeRequestMetrics metrics = ClientRequestsMetricsProvider.instance.metrics(KEYSPACE).rangeMetrics;
        long failures = metrics.failures.getCount();
        long unavailables = metrics.unavailables.getCount();
        assertThatThrownBy(() -> sim.readByRounds(space, () -> space.full = true))
        .isInstanceOfSatisfying(ReadFailureException.class,
                                e -> assertEquals(Collections.singleton(RequestFailureReason.INDEX_OVERLOADED),
                                                  new HashSet<>(e.failureReasonByEndpoint.values())));
        assertEquals(failures + 1, metrics.failures.getCount());
        assertEquals(unavailables, metrics.unavailables.getCount());
        assertEquals(0, space.total);
    }

    /**
     * An answer that the coordinator cannot take fails the read, instead of leaving it to time out.
     */
    @Test
    public void answerThatCannotBeTakenFailsTheRead()
    {
        Sim sim = new Sim(new Random(6), 2, 1, 1, ConsistencyLevel.ONE);
        sim.fill(50, 1, false, 0, 0);
        sim.answerWrongType = true;
        assertThatThrownBy(() -> sim.readAndCheck(new Space(4 * FLOOR), sim.plans, Integer.MAX_VALUE, "wrong type"))
        .hasRootCauseInstanceOf(ReadFailureException.class)
        .rootCause()
        .satisfies(e -> assertTrue(((ReadFailureException) e).failureReasonByEndpoint
                                   .containsValue(RequestFailureReason.UNKNOWN)));
        assertEquals(0, sim.requestsFromTheGreatestToken.get());
    }

    /**
     * A replica aborts its read for its tombstones: the read fails as a read callback fails it.
     */
    @Test
    public void tombstoneAbortFailsTheReadWithAnAbort()
    {
        readAbortedBy(ParamType.TOMBSTONE_FAIL, TombstoneAbortException.class);
    }

    /**
     * A replica aborts its read for its size: the read fails as a read callback fails it.
     */
    @Test
    public void readSizeAbortFailsTheReadWithAnAbort()
    {
        readAbortedBy(ParamType.LOCAL_READ_SIZE_FAIL, ReadSizeAbortException.class);
    }

    private void readAbortedBy(ParamType abort, Class<? extends ReadAbortException> expected)
    {
        Sim sim = new Sim(new Random(7), 2, 1, 1, ConsistencyLevel.ONE);
        sim.fill(50, 1, false, 0, 0);
        sim.abort = abort;
        Space space = new Space(4 * FLOOR);
        CoordinatorWarnings.init();
        try
        {
            assertThatThrownBy(() -> sim.readAndCheck(space, sim.plans, Integer.MAX_VALUE, "abort"))
            .hasRootCauseInstanceOf(expected)
            .rootCause()
            .satisfies(e -> {
                ReadAbortException abortException = (ReadAbortException) e;
                assertTrue(abortException.received + " received", abortException.received <= abortException.blockFor);
            });
        }
        finally
        {
            CoordinatorWarnings.reset();
        }
        assertEquals(0, space.total);
    }

    /**
     * A page whose rows all come in the first answer: the consumer reads them without a request being sent.
     */
    @Test
    public void pageInTheFirstAnswerSendsNoMoreRequests() throws Throwable
    {
        Sim sim = new Sim(new Random(8), 1, 1, 1, ConsistencyLevel.ONE);
        sim.fill(300, 1, false, 0, 0);
        List<DecoratedKey> returned = sim.readAndCheck(new Space(1 << 30), sim.plans, 20, "page in the first answer");
        assertEquals(20, returned.size());
        assertEquals(1, sim.requestsAtFirstRow);
        assertEquals(1, sim.requests.get());
    }

    /**
     * Replicas report the whole ring as not indexed: the plan is handed, for each answer, only the ranges that its
     * request asked.
     */
    @Test
    public void reportedSubRangesAreCutToTheRangesAsked() throws Throwable
    {
        Sim sim = new Sim(new Random(5), 3, 4, 2, ConsistencyLevel.QUORUM);
        sim.fill(300, 1, false, 0, 0);
        sim.earlyStop = 0.2;
        sim.reportRing = true;
        MergeIndex.recordResults = true;
        try
        {
            sim.readAndCheck(new Space(2 * FLOOR), sim.plans, Integer.MAX_VALUE, "reported sub-ranges");
        }
        finally
        {
            MergeIndex.recordResults = false;
        }
        assertFalse(MergeIndex.results.isEmpty());
        Range<Token> ring = sim.ring();
        for (Object[] reported : MergeIndex.results)
        {
            InetAddressAndPort from = (InetAddressAndPort) reported[0];
            IndexReadResult result = (IndexReadResult) reported[1];
            assertTrue(from + " was handed " + result.notIndexed,
                       sim.askedTokenRanges.get(from).contains(result.notIndexed));
            assertFalse(result.notIndexed.contains(ring));
        }
    }

    /**
     * Random rings and levels whose replicas fail, from their first request or after answers whose rows were kept, with
     * a reason that is retried, or report ranges not indexed, or incomplete with a plan that refuses that, after a
     * first answer; small spaces discard rows of replaced attempts. Each version of a row is on enough replicas that
     * any places on distinct replicas see it: the read returns what a correct read returns, or fails only when a range
     * may have no replica left; its reservation stays within its bound and nothing stays reserved.
     */
    @Test
    public void randomizedRetriesMatchTheOracle() throws Throwable
    {
        long seed = TEST_RANDOM_SEED.getLong(System.nanoTime());
        logger.info("Seed {}: -D{}={} reproduces the data", seed, TEST_RANDOM_SEED.getKey(), seed);
        Random random = new Random(seed);
        MergeIndex.retries = true;
        int substitutedAndDiscarded = 0;
        int failed = 0;
        for (int run = 0; run < 100; run++)
        {
            Random data = new Random(random.nextLong());
            int nodes = 2 + data.nextInt(5);
            ConsistencyLevel level = data.nextInt(4) == 0 ? ConsistencyLevel.ONE : ConsistencyLevel.QUORUM;
            Sim sim = new Sim(data, nodes, data.nextBoolean() ? 1 : 4, 2 + data.nextInt(4), level);
            MergeIndex.strict = data.nextBoolean();
            sim.fillOnEnoughReplicas(20 + data.nextInt(300), 1 + data.nextInt(3), data.nextBoolean(),
                                     data.nextInt(3) == 0 ? 1 : 0);
            sim.earlyStop = data.nextBoolean() ? 0 : 0.2;
            sim.stopBetween = data.nextBoolean();
            for (InetAddressAndPort node : sim.nodes)
            {
                if (data.nextInt(3) == 0)
                    sim.faults.put(node, randomFault(data));
            }
            long[] spaces = { FLOOR, 2 * FLOOR, 8 * FLOOR, 1 << 30 };
            Space space = new Space(spaces[data.nextInt(spaces.length)]);
            int limit = data.nextInt(3) == 0 ? Integer.MAX_VALUE : 1 + data.nextInt(60);
            String context = "seed " + seed + ", run " + run + ", " + sim + ", faults " + sim.faults + ", strict "
                             + MergeIndex.strict + ", space " + space.size + ", limit " + limit;
            try
            {
                sim.readAndCheck(space, sim.plans, limit, context);
                if (sim.last.attemptCount() > sim.last.endpoints() && sim.last.discardedTokens() > 0)
                    substitutedAndDiscarded++;
            }
            catch (AssertionError e)
            {
                Throwable cause = e.getCause();
                boolean failure = cause instanceof ReadFailureException || cause instanceof ReadTimeoutException;
                if (!failure || !sim.mayRunOutOfReplicas())
                    throw e;
                assertEquals(context, 0, space.total);
                failed++;
            }
        }
        logger.info("{} runs substituted and discarded, {} failed with no replica left", substitutedAndDiscarded,
                    failed);
        assertTrue(substitutedAndDiscarded > 0);
    }

    /**
     * A replica fails while its rows are ahead of the frontier, where another one lags, in a space that is short: the
     * attempts at the frontier get the space that is discarded for them, whatever substitutes wait ahead of it, so the
     * read ends. Some of the rows that the replaced replica gave are discarded later, in ranges that it had completed,
     * and its substitutes read them again: runs are added until that has happened.
     */
    @Test
    public void rowsOfAReplacedReplicaAreDiscardedAndReadAgain() throws Throwable
    {
        long seed = TEST_RANDOM_SEED.getLong(System.nanoTime());
        MergeIndex.retries = true;
        Random random = new Random(seed);
        int discarded = 0;
        int run = 0;
        for (; run < 40 || (discarded == 0 && run < 400); run++)
        {
            Random data = new Random(random.nextLong());
            Sim sim = new Sim(data, 5, 4, 5, ConsistencyLevel.QUORUM);
            sim.rowSize = 4000;
            sim.fillOnEnoughReplicas(200, 3, true, 0);
            sim.earlyStop = data.nextBoolean() ? 0.2 : 0.05;
            sim.laggard = sim.contacted().get(1);
            sim.faults.put(sim.contacted().get(0),
                           new Fault(Fault.Kind.FAIL, 4 + data.nextInt(5), RequestFailureReason.INDEX_OVERLOADED));
            Space space = new Space((run % 2 == 0 ? 2 : 4) * FLOOR);
            sim.readAndCheck(space, sim.plans, Integer.MAX_VALUE, "seed " + seed + ", run " + run + ", " + sim);
            discarded += sim.last.discardedOfReplaced();
        }
        logger.info("Seed {}: {} runs discarded {} partitions of a replaced replica", seed, run, discarded);
        assertTrue("seed " + seed, discarded > 0);
    }

    private static Fault randomFault(Random random)
    {
        Fault.Kind[] kinds = { Fault.Kind.FAIL, Fault.Kind.NOT_INDEXED_ALL, Fault.Kind.NOT_INDEXED_FIRST,
                               Fault.Kind.INCOMPLETE_FIRST };
        RequestFailureReason[] reasons = { RequestFailureReason.INDEX_NOT_AVAILABLE,
                                           RequestFailureReason.INDEX_BUILD_IN_PROGRESS,
                                           RequestFailureReason.INDEX_OVERLOADED, RequestFailureReason.TIMEOUT };
        return new Fault(kinds[random.nextInt(kinds.length)], 1 + random.nextInt(3),
                         reasons[random.nextInt(reasons.length)]);
    }

    /**
     * At {@code QUORUM} with 5 replicas, two of the replicas contacted first fail, one after rows of its were kept:
     * their places move to the two others, and the read returns the versions that every 3 replicas see. A third failure
     * leaves a place without a replica, and the read fails.
     */
    @Test
    public void twoFailuresAtQuorumAreRetriedAndAThirdFailsTheRead() throws Throwable
    {
        MergeIndex.retries = true;
        Sim sim = new Sim(new Random(11), 5, 1, 5, ConsistencyLevel.QUORUM);
        sim.fillOnEnoughReplicas(300, 3, true, 0);
        List<InetAddressAndPort> contacted = sim.contacted();
        sim.faults.put(contacted.get(0), new Fault(Fault.Kind.FAIL, 1, RequestFailureReason.INDEX_NOT_AVAILABLE));
        sim.faults.put(contacted.get(1), new Fault(Fault.Kind.FAIL, 2, RequestFailureReason.INDEX_OVERLOADED));
        sim.readAndCheck(new Space(FLOOR), sim.plans, Integer.MAX_VALUE, "two failures");
        assertTrue(sim.last.attemptCount() > sim.last.endpoints());

        sim.faults.put(contacted.get(2), new Fault(Fault.Kind.FAIL, 1, RequestFailureReason.INDEX_NOT_AVAILABLE));
        Space space = new Space(FLOOR);
        assertThatThrownBy(() -> sim.readAndCheck(space, sim.plans, Integer.MAX_VALUE, "three failures"))
        .hasRootCauseInstanceOf(ReadFailureException.class);
        assertEquals(0, space.total);
    }

    /**
     * Without retries per range, a failure that could be retried fails the read, as before.
     */
    @Test
    public void failureFailsTheReadWithoutRetries()
    {
        Sim sim = new Sim(new Random(12), 3, 1, 3, ConsistencyLevel.ONE);
        sim.fillOnEnoughReplicas(100, 1, false, 0);
        sim.faults.put(sim.contacted().get(0), new Fault(Fault.Kind.FAIL, 1, RequestFailureReason.INDEX_NOT_AVAILABLE));
        assertThatThrownBy(() -> sim.readAndCheck(new Space(1 << 30), sim.plans, Integer.MAX_VALUE, "no retries"))
        .hasRootCauseInstanceOf(ReadFailureException.class);
        assertEquals(sim.last.endpoints(), sim.last.attemptCount());
    }

    /**
     * A failure with less time left than a retry needs fails the read with its reason, a timeout as such.
     */
    @Test
    public void failureCloseToTheDeadlineIsNotRetried()
    {
        MergeIndex.retries = true;
        Sim sim = new Sim(new Random(13), 3, 1, 3, ConsistencyLevel.ONE);
        sim.fillOnEnoughReplicas(100, 1, false, 0);
        sim.faults.put(sim.contacted().get(0), new Fault(Fault.Kind.FAIL, 1, RequestFailureReason.TIMEOUT));
        sim.clockOffset.set(Math.min(DatabaseDescriptor.getRangeRpcTimeout(NANOSECONDS),
                                     DatabaseDescriptor.getNativeTransportTimeout(NANOSECONDS))
                            - StopPositionCoordinator.MIN_RETRY_NANOS + TimeUnit.MILLISECONDS.toNanos(10));
        assertThatThrownBy(() -> sim.readAndCheck(new Space(1 << 30), sim.plans, Integer.MAX_VALUE, "deadline"))
        .hasRootCauseInstanceOf(ReadTimeoutException.class);
        assertEquals(sim.last.endpoints(), sim.last.attemptCount());
    }

    /**
     * A replica reports a range not indexed in its second answer: that range alone is read from another replica, from
     * where the answer started, and the replica keeps its other ranges.
     */
    @Test
    public void rangeReportedNotIndexedAfterAFirstAnswerIsReadElsewhere() throws Throwable
    {
        MergeIndex.retries = true;
        Sim sim = new Sim(new Random(14), 3, 4, 3, ConsistencyLevel.QUORUM);
        sim.fillOnEnoughReplicas(300, 2, false, 0);
        sim.earlyStop = 0.2;
        sim.faults.put(sim.contacted().get(0), new Fault(Fault.Kind.NOT_INDEXED_FIRST, 2, null));
        sim.readAndCheck(new Space(1 << 30), sim.plans, Integer.MAX_VALUE, "not indexed");
        assertTrue(sim.last.attemptCount() > sim.last.endpoints());
    }

    /**
     * A range reported incomplete after a first answer is read from another replica when the plan refuses it
     * ({@code "strict": true}), and used otherwise.
     */
    @Test
    public void rangeReportedIncompleteIsReadElsewhereOnlyWhenStrict() throws Throwable
    {
        MergeIndex.retries = true;
        for (boolean strict : new boolean[]{ false, true })
        {
            MergeIndex.strict = strict;
            Sim sim = new Sim(new Random(15), 3, 4, 3, ConsistencyLevel.QUORUM);
            sim.fillOnEnoughReplicas(300, 2, false, 0);
            sim.earlyStop = 0.2;
            sim.faults.put(sim.contacted().get(0), new Fault(Fault.Kind.INCOMPLETE_FIRST, 2, null));
            sim.readAndCheck(new Space(1 << 30), sim.plans, Integer.MAX_VALUE, "incomplete, strict " + strict);
            assertEquals(strict, sim.last.attemptCount() > sim.last.endpoints());
        }
    }

    /**
     * Simulated replicas, and the network between them and the coordinator.
     */
    private final class Sim
    {
        final Random random;
        final List<InetAddressAndPort> nodes = new ArrayList<>();
        final List<ReplicaPlan.ForRangeRead> plans = new ArrayList<>();
        final Map<InetAddressAndPort, TreeMap<DecoratedKey, List<PartitionUpdate>>> applied = new HashMap<>();
        final List<DecoratedKey> keys = new ArrayList<>();
        final int rf;
        final ConsistencyLevel consistency;
        final int tokensPerNode;
        final AtomicInteger pointReads = new AtomicInteger();
        final AtomicInteger requests = new AtomicInteger();
        final Map<InetAddressAndPort, Set<List<Range<Token>>>> askedTokenRanges = new ConcurrentHashMap<>();
        final Map<InetAddressAndPort, Map<DecoratedKey, ImmutableBTreePartition>> states = new ConcurrentHashMap<>();
        double earlyStop;
        // a node that stops after one token in every answer
        InetAddressAndPort laggard;
        boolean stopBetween;
        boolean stopAtMaxToken;
        boolean reportRing;
        boolean answerWrongType;
        // a read warning that fails the answers of the first node
        @Nullable
        ParamType abort;
        // the requests sent when the consumer got its first row
        int requestsAtFirstRow = -1;
        long largestRow;
        final AtomicInteger requestsFromTheGreatestToken = new AtomicInteger();
        int rowSize = 100;
        // what goes wrong on a node, from one of its requests
        final Map<InetAddressAndPort, Fault> faults = new HashMap<>();
        final Map<InetAddressAndPort, AtomicInteger> requestsTo = new ConcurrentHashMap<>();
        // added to the clock of the coordinator
        final AtomicLong clockOffset = new AtomicLong();
        // whether every version is on enough replicas that the read sees it whichever replicas serve the places
        boolean onEnoughReplicas;
        StopPositionCoordinator last;

        Sim(Random random, int nodeCount, int tokensPerNode, int rf, ConsistencyLevel consistency)
        {
            this.random = random;
            this.rf = Math.min(rf, nodeCount);
            this.consistency = consistency;
            this.tokensPerNode = tokensPerNode;
            for (int i = 0; i < nodeCount; i++)
            {
                try
                {
                    nodes.add(InetAddressAndPort.getByAddress(new byte[]{ 127, 2, 0, (byte) (i + 1) }));
                }
                catch (UnknownHostException e)
                {
                    throw new AssertionError(e);
                }
                applied.put(nodes.get(i), new TreeMap<>());
            }
            TreeMap<Long, InetAddressAndPort> ring = new TreeMap<>();
            for (InetAddressAndPort node : nodes)
            {
                for (int t = 0; t < tokensPerNode; t++)
                {
                    long token = random.nextLong();
                    if (token != Long.MIN_VALUE)
                        ring.put(token, node);
                }
            }
            List<Long> ringTokens = new ArrayList<>(ring.keySet());
            Keyspace keyspace = Keyspace.open(KEYSPACE);
            Token minimum = Murmur3Partitioner.instance.getMinimumToken();
            for (int i = 0; i <= ringTokens.size(); i++)
            {
                Token left = i == 0 ? minimum : new LongToken(ringTokens.get(i - 1));
                Token right = i == ringTokens.size() ? minimum : new LongToken(ringTokens.get(i));
                int owner = i == ringTokens.size() ? 0 : i;
                List<InetAddressAndPort> replicas = new ArrayList<>();
                for (int j = 0; replicas.size() < this.rf; j++)
                {
                    InetAddressAndPort node = ring.get(ringTokens.get((owner + j) % ringTokens.size()));
                    if (!replicas.contains(node))
                        replicas.add(node);
                }
                Collections.shuffle(replicas, random);
                Range<Token> range = new Range<>(left, right);
                Replica[] all = new Replica[replicas.size()];
                for (int r = 0; r < all.length; r++)
                    all[r] = Replica.fullReplica(replicas.get(r), range);
                int places = consistency == ConsistencyLevel.ONE ? 1
                             : consistency == ConsistencyLevel.ALL ? this.rf : this.rf / 2 + 1;
                plans.add(new ReplicaPlan.ForRangeRead(keyspace, keyspace.getReplicationStrategy(), consistency,
                                                       Range.makeRowRange(range), EndpointsForRange.of(all),
                                                       EndpointsForRange.of(Arrays.copyOf(all, places)), 1));
            }
        }

        @Override
        public String toString()
        {
            return nodes.size() + " nodes, " + tokensPerNode + " tokens, rf " + rf + ", " + consistency + ", "
                   + keys.size() + " keys, early stop " + earlyStop + ", stop between " + stopBetween
                   + ", stop at the greatest token " + stopAtMaxToken;
        }

        Range<Token> ring()
        {
            Token minimum = Murmur3Partitioner.instance.getMinimumToken();
            return new Range<>(minimum, minimum);
        }

        DecoratedKey key(int k)
        {
            return cfs.metadata().partitioner.decorateKey(ByteBufferUtil.bytes(k));
        }

        PartitionUpdate row(DecoratedKey key, long timestamp, int value, int size)
        {
            TableMetadata metadata = cfs.metadata();
            return new RowUpdateBuilder(metadata, timestamp, key.getKey()).add("v", value)
                                                                          .add("p", ByteBuffer.allocate(size))
                                                                          .build()
                                                                          .getPartitionUpdate(metadata);
        }

        void put(int node, DecoratedKey key, PartitionUpdate... versions)
        {
            applied.get(nodes.get(node)).put(key, new ArrayList<>(Arrays.asList(versions)));
            if (!keys.contains(key))
            {
                keys.add(key);
                Collections.sort(keys);
            }
        }

        void fill(int count, int versions, boolean deletes, double missing, int largeRows)
        {
            long timestamp = 1000;
            for (int k = 0; k < count; k++)
            {
                DecoratedKey key = key(k);
                keys.add(key);
                List<PartitionUpdate> history = new ArrayList<>();
                int n = 1 + random.nextInt(versions);
                for (int i = 0; i < n; i++)
                {
                    timestamp += 1 + random.nextInt(3);
                    if (deletes && random.nextInt(5) == 0)
                    {
                        history.add(PartitionUpdate.fullPartitionDelete(cfs.metadata(), key, timestamp,
                                                                        FBUtilities.nowInSeconds()));
                    }
                    else
                    {
                        int size = rowSize;
                        if (largeRows > 0 && random.nextInt(10) == 0)
                            size = largeRows == 1 ? (int) FLOOR + random.nextInt(20_000) : (int) (8 * FLOOR + 1);
                        history.add(row(key, timestamp, random.nextInt(3) == 0 ? MATCH + 1 : MATCH, size));
                    }
                }
                for (InetAddressAndPort replica : replicasOf(key))
                {
                    List<PartitionUpdate> mine = new ArrayList<>();
                    for (PartitionUpdate update : history)
                    {
                        if (random.nextDouble() >= missing)
                            mine.add(update);
                    }
                    if (!mine.isEmpty())
                        applied.get(replica).put(key, mine);
                }
            }
            Collections.sort(keys);
        }

        /**
         * As {@link #fill}, but each version is on at least the replicas of its range less its places plus one, so that
         * places on distinct replicas always see it.
         */
        void fillOnEnoughReplicas(int count, int versions, boolean deletes, int largeRows)
        {
            onEnoughReplicas = true;
            long timestamp = 1000;
            int places = places();
            for (int k = 0; k < count; k++)
            {
                DecoratedKey key = key(k);
                keys.add(key);
                List<InetAddressAndPort> replicas = replicasOf(key);
                int copies = replicas.size() - Math.min(places, replicas.size()) + 1;
                int n = 1 + random.nextInt(versions);
                for (int i = 0; i < n; i++)
                {
                    timestamp += 1 + random.nextInt(3);
                    PartitionUpdate update;
                    if (deletes && random.nextInt(5) == 0)
                    {
                        update = PartitionUpdate.fullPartitionDelete(cfs.metadata(), key, timestamp,
                                                                     FBUtilities.nowInSeconds());
                    }
                    else
                    {
                        int size = rowSize;
                        if (largeRows > 0 && random.nextInt(10) == 0)
                            size = (int) FLOOR + random.nextInt(20_000);
                        update = row(key, timestamp, random.nextInt(3) == 0 ? MATCH + 1 : MATCH, size);
                    }
                    List<InetAddressAndPort> holders = new ArrayList<>(replicas);
                    Collections.shuffle(holders, random);
                    int on = copies + random.nextInt(replicas.size() - copies + 1);
                    for (InetAddressAndPort replica : holders.subList(0, on))
                        applied.get(replica).computeIfAbsent(key, x -> new ArrayList<>()).add(update);
                }
            }
            Collections.sort(keys);
        }

        int places()
        {
            return consistency == ConsistencyLevel.ONE ? 1 : consistency == ConsistencyLevel.ALL ? rf : rf / 2 + 1;
        }

        /**
         * @return the replicas contacted first for the ranges, in the order of the ranges
         */
        List<InetAddressAndPort> contacted()
        {
            List<InetAddressAndPort> contacted = new ArrayList<>();
            for (ReplicaPlan.ForRangeRead plan : plans)
            {
                for (Replica replica : plan.contacts())
                {
                    if (!contacted.contains(replica.endpoint()))
                        contacted.add(replica.endpoint());
                }
            }
            return contacted;
        }

        /**
         * @return whether a range may be left without a replica for one of its places: it has more faulty replicas than
         * spare ones
         */
        boolean mayRunOutOfReplicas()
        {
            for (ReplicaPlan.ForRangeRead plan : plans)
            {
                int faulty = 0;
                for (Replica replica : plan.readCandidates())
                {
                    if (faults.containsKey(replica.endpoint()))
                        faulty++;
                }
                if (faulty > plan.readCandidates().size() - plan.contacts().size())
                    return true;
            }
            return false;
        }

        private ReplicaPlan.ForRangeRead planOf(List<ReplicaPlan.ForRangeRead> readPlans, DecoratedKey key)
        {
            for (ReplicaPlan.ForRangeRead plan : readPlans)
            {
                if (plan.range().contains(key))
                    return plan;
            }
            return null;
        }

        private List<InetAddressAndPort> replicasOf(DecoratedKey key)
        {
            List<InetAddressAndPort> replicas = new ArrayList<>();
            for (Replica replica : planOf(plans, key).readCandidates())
                replicas.add(replica.endpoint());
            return replicas;
        }

        /**
         * @return the ranges after the key, the first one cut at it
         */
        List<ReplicaPlan.ForRangeRead> plansAfter(DecoratedKey start)
        {
            List<ReplicaPlan.ForRangeRead> after = new ArrayList<>();
            for (ReplicaPlan.ForRangeRead plan : plans)
            {
                AbstractBounds<PartitionPosition> range = plan.range();
                if (range.contains(start))
                {
                    if (!range.right.equals(start))
                    {
                        after.add(new ReplicaPlan.ForRangeRead(plan.keyspace(), plan.replicationStrategy(),
                                                               plan.consistencyLevel(), new Range<>(start, range.right),
                                                               plan.readCandidates(), plan.contacts(), 1));
                    }
                }
                else if (!after.isEmpty())
                {
                    after.add(plan);
                }
            }
            return after;
        }

        /**
         * @return the merged versions that a replica holds for a key, or {@code null} if it holds none
         */
        @Nullable
        ImmutableBTreePartition stateOf(InetAddressAndPort node, DecoratedKey key)
        {
            List<PartitionUpdate> versions = applied.get(node).get(key);
            if (versions == null)
                return null;
            return states.computeIfAbsent(node, n -> new ConcurrentHashMap<>())
                         .computeIfAbsent(key, k -> merged(versions));
        }

        private ImmutableBTreePartition merged(List<PartitionUpdate> versions)
        {
            return ImmutableBTreePartition.create(PartitionUpdate.merge(versions).unfilteredIterator());
        }

        /**
         * @return the live row of the partition when it matches, or {@code null}
         */
        @Nullable
        Row matching(@Nullable ImmutableBTreePartition partition, long nowInSec)
        {
            if (partition == null)
                return null;
            try (RowIterator rows = UnfilteredRowIterators.filter(partition.unfilteredIterator(), nowInSec))
            {
                while (rows.hasNext())
                {
                    Row row = rows.next();
                    Cell<?> cell = row.getCell(column);
                    if (cell != null && cell.isLive(nowInSec) && ByteBufferUtil.toInt(cell.buffer()) == MATCH)
                        return row;
                }
            }
            return null;
        }

        /**
         * @return the keys that a correct read returns: those whose versions on the contacted places merge to a live
         * row that matches, in token order
         */
        List<DecoratedKey> oracle(List<ReplicaPlan.ForRangeRead> readPlans, long nowInSec, int limit)
        {
            List<DecoratedKey> expected = new ArrayList<>();
            for (DecoratedKey key : keys)
            {
                ReplicaPlan.ForRangeRead plan = planOf(readPlans, key);
                if (plan == null)
                    continue;
                List<PartitionUpdate> union = new ArrayList<>();
                for (Replica place : onEnoughReplicas ? plan.readCandidates() : plan.contacts())
                {
                    List<PartitionUpdate> versions = applied.get(place.endpoint()).get(key);
                    if (versions != null)
                        union.addAll(versions);
                }
                if (!union.isEmpty() && matching(merged(union), nowInSec) != null)
                    expected.add(key);
                if (expected.size() >= limit)
                    break;
            }
            return expected;
        }

        private synchronized double nextDouble()
        {
            return random.nextDouble();
        }

        private synchronized int nextInt(int bound)
        {
            return random.nextInt(bound);
        }

        private void onRangeRequest(Message<?> message, InetAddressAndPort to)
        {
            requests.incrementAndGet();
            int sent = requestsTo.computeIfAbsent(to, t -> new AtomicInteger()).incrementAndGet();
            Fault fault = faults.get(to);
            if (fault != null && sent >= fault.atRequest)
            {
                if (fault.kind == Fault.Kind.FAIL)
                {
                    network.execute(() -> {
                        RequestCallbacks callbacks = MessagingService.instance().callbacks;
                        RequestCallbacks.CallbackInfo callback = callbacks.remove(message.id(), to);
                        if (callback != null)
                            callback.callback.onFailure(to, fault.reason);
                    });
                    return;
                }
            }
            for (DataRange range : ((MultiRangeReadCommand) message.payload).ranges())
            {
                if (range.keyRange().left.getToken().equals(Murmur3Partitioner.instance.getMaximumToken()))
                    requestsFromTheGreatestToken.incrementAndGet();
            }
            timer.schedule(() -> network.execute(() -> answerRange(message, to)), nextInt(300), TimeUnit.MICROSECONDS);
        }

        private void answerRange(Message<?> message, InetAddressAndPort to)
        {
            RequestCallbacks.CallbackInfo callback = MessagingService.instance().callbacks.remove(message.id(), to);
            if (callback == null)
                return;
            try
            {
                MultiRangeReadCommand command = (MultiRangeReadCommand) message.payload;
                IndexReadRequest limits = (IndexReadRequest) message.header.params().get(ParamType.INDEX_READ_REQUEST);
                List<ImmutableBTreePartition> answered = new ArrayList<>();
                Token stop = answer(to, command, limits, answered);

                List<AbstractBounds<PartitionPosition>> asked = new ArrayList<>();
                for (DataRange range : command.ranges())
                    asked.add(range.keyRange());
                List<Range<Token>> notIndexed = Collections.emptyList();
                List<Range<Token>> incomplete = Collections.emptyList();
                Fault fault = faults.get(to);
                if (fault != null && requestsTo.get(to).get() == fault.atRequest)
                {
                    List<Range<Token>> first = Collections.singletonList(tokens(asked.get(0)));
                    if (fault.kind == Fault.Kind.NOT_INDEXED_ALL)
                        notIndexed = Collections.singletonList(ring());
                    else if (fault.kind == Fault.Kind.NOT_INDEXED_FIRST)
                        notIndexed = first;
                    else if (fault.kind == Fault.Kind.INCOMPLETE_FIRST)
                        incomplete = first;
                }
                if (reportRing)
                {
                    IndexReadResult ring = new IndexReadResult(null, Collections.singletonList(ring()),
                                                               Collections.emptyList(), 0);
                    askedTokenRanges.computeIfAbsent(to, t -> ConcurrentHashMap.newKeySet())
                                    .add(StopPositionCoordinator.intersect(ring, asked).notIndexed);
                    notIndexed = ring.notIndexed;
                }
                Partitions partitions = new Partitions(cfs.metadata(), answered);
                ReadResponse response = answerWrongType
                                        ? ReadResponse.createSimpleDataResponse(partitions, command.columnFilter())
                                        : roundTrip(command.createResponse(partitions,
                                                                           RepairedDataInfo.NO_OP_REPAIRED_DATA_INFO),
                                                    MultiRangeReadResponse.serializer);
                EnumMap<ParamType, Object> params = new EnumMap<>(ParamType.class);
                params.put(ParamType.INDEX_READ_RESULT,
                           new IndexReadResult(stop, notIndexed, incomplete, 0));
                if (abort != null && to.equals(nodes.get(0)))
                    params.put(abort, abort == ParamType.TOMBSTONE_FAIL ? (Object) 1000 : (Object) 1000L);
                callback.callback.onResponse(Message.remoteResponse(to, Verb.MULTI_RANGE_RSP, params, response));
            }
            catch (Throwable t)
            {
                logger.error("The simulated replica {} failed", to, t);
                callback.callback.onFailure(to, RequestFailureReason.UNKNOWN);
            }
        }

        /**
         * Visits the keys of the ranges asked in order, adds the partitions that match, and stops after a token at the
         * limits of the request or at random.
         *
         * @return the stop position, or {@code null} if every range was visited
         */
        @Nullable
        private Token answer(InetAddressAndPort to, MultiRangeReadCommand command, IndexReadRequest limits,
                             List<ImmutableBTreePartition> answered)
        {
            long nowInSec = command.nowInSec();
            TreeMap<DecoratedKey, List<PartitionUpdate>> local = applied.get(to);
            List<DataRange> ranges = command.ranges();
            Token previous = null;
            long rows = 0;
            long bytes = 0;
            for (int i = 0; i < ranges.size(); i++)
            {
                AbstractBounds<PartitionPosition> bounds = ranges.get(i).keyRange();
                NavigableSet<DecoratedKey> candidates = local.navigableKeySet();
                if (!bounds.left.isMinimum())
                {
                    // the keys of the left token sort after its empty key
                    candidates = candidates.tailSet(new BufferDecoratedKey(bounds.left.getToken(),
                                                                           ByteBufferUtil.EMPTY_BYTE_BUFFER), true);
                }
                for (DecoratedKey key : candidates)
                {
                    if (!bounds.right.isMinimum() && key.compareTo(bounds.right) > 0)
                        break;
                    if (!bounds.contains(key))
                        continue;
                    Token token = key.getToken();
                    if (previous != null && !token.equals(previous)
                        && (rows >= limits.rowLimit || bytes >= limits.byteLimit || to.equals(laggard)
                            || nextDouble() < earlyStop))
                        return stopAfter(previous, token);
                    ImmutableBTreePartition state = stateOf(to, key);
                    Row row = matching(state, nowInSec);
                    if (row != null)
                    {
                        answered.add(state);
                        rows++;
                        bytes += row.dataSize();
                        synchronized (this)
                        {
                            largestRow = Math.max(largestRow, row.dataSize());
                        }
                    }
                    previous = token;
                }
                // the end of a range is a place to stop too, once past a token
                if (i < ranges.size() - 1 && previous != null && !bounds.right.isMinimum()
                    && nextDouble() < earlyStop / 2 && bounds.right.getToken().compareTo(previous) >= 0)
                    return bounds.right.getToken();
            }
            AbstractBounds<PartitionPosition> last = ranges.get(ranges.size() - 1).keyRange();
            if (stopAtMaxToken && last.right.isMinimum() && nextDouble() < 0.5)
                return Murmur3Partitioner.instance.getMaximumToken();
            return null;
        }

        /**
         * @return the last token visited, or any token between it and the next key
         */
        private Token stopAfter(Token previous, Token next)
        {
            long low = ((LongToken) previous).token;
            long high = ((LongToken) next).token - 1;
            if (!stopBetween || high <= low)
                return previous;
            BigInteger span = BigInteger.valueOf(high).subtract(BigInteger.valueOf(low));
            long offset = new BigDecimal(span).multiply(BigDecimal.valueOf(nextDouble())).longValue();
            return new LongToken(BigInteger.valueOf(low).add(BigInteger.valueOf(offset)).longValue());
        }

        /**
         * @return the tokens of a key range, those of its left key included
         */
        private Range<Token> tokens(AbstractBounds<PartitionPosition> bounds)
        {
            Token left = bounds.left.getToken();
            if (!left.isMinimum())
                left = new LongToken(((LongToken) left).token - 1);
            return new Range<>(left, bounds.right.getToken());
        }

        private void onPointRead(Message<?> message, InetAddressAndPort to)
        {
            pointReads.incrementAndGet();
            network.execute(() -> {
                RequestCallbacks.CallbackInfo callback = MessagingService.instance().callbacks.remove(message.id(), to);
                if (callback == null)
                    return;
                try
                {
                    SinglePartitionReadCommand command = (SinglePartitionReadCommand) message.payload;
                    ImmutableBTreePartition state = stateOf(to, command.partitionKey());
                    List<ImmutableBTreePartition> partitions = state == null ? Collections.emptyList()
                                                                             : Collections.singletonList(state);
                    ReadResponse response = roundTrip(command.createResponse(new Partitions(cfs.metadata(), partitions),
                                                                             RepairedDataInfo.NO_OP_REPAIRED_DATA_INFO),
                                                      ReadResponse.serializer);
                    callback.callback.onResponse(Message.remoteResponse(to, Verb.READ_RSP, Message.NO_PARAMS,
                                                                        response));
                }
                catch (Throwable t)
                {
                    logger.error("The simulated replica {} failed", to, t);
                    callback.callback.onFailure(to, RequestFailureReason.UNKNOWN);
                }
            });
        }

        private ReadResponse roundTrip(ReadResponse response, IVersionedSerializer<ReadResponse> serializer)
        throws IOException
        {
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                serializer.serialize(response, out, MessagingService.current_version);
                return serializer.deserialize(new DataInputBuffer(out.toByteArray()), MessagingService.current_version);
            }
        }

        /**
         * Reads through the coordinator, checks the keys returned against a correct read, the reservation against its
         * bound, and that nothing stays reserved.
         *
         * @return the keys returned
         */
        List<DecoratedKey> readAndCheck(Space space, List<ReplicaPlan.ForRangeRead> readPlans, int limit,
                                        String context) throws Throwable
        {
            MergeIndex.space = space;
            BiPredicate<Message<?>, InetAddressAndPort> sink = answering();
            PartitionRangeReadCommand command = command(limit);
            List<DecoratedKey> expected = oracle(readPlans, command.nowInSec(), limit);
            MessagingService.instance().outboundSink.add(sink);
            List<DecoratedKey> returned = new ArrayList<>();
            long expectedBytes = limit == Integer.MAX_VALUE ? 0 : limit * 200L;
            StopPositionCoordinator coordinator =
                new StopPositionCoordinator(command, readPlans, limit, expectedBytes,
                                            StopPositionCoordinator.MessagingTransport.instance,
                                            Dispatcher.RequestTime.forImmediateExecution(),
                                            QueryInfoTracker.ReadTracker.NOOP, ranges -> {},
                                            () -> Clock.Global.nanoTime() + clockOffset.get());
            last = coordinator;
            requestsTo.clear();
            try
            {
                coordinator.start(true);
                while (returned.size() < limit && coordinator.hasNext())
                {
                    try (RowIterator partition = coordinator.next())
                    {
                        if (returned.isEmpty())
                            requestsAtFirstRow = requests.get();
                        returned.add(partition.partitionKey());
                    }
                }
                assertEquals(context, expected, returned);
            }
            catch (Throwable t)
            {
                throw new AssertionError(context, t);
            }
            finally
            {
                coordinator.close();
                MessagingService.instance().outboundSink.remove(sink);
            }
            long bound;
            synchronized (this)
            {
                bound = space.size + (long) coordinator.attemptCount() * largestRow
                        + (coordinator.ignoredAnswers() + 1L) * coordinator.firstByteLimit();
            }
            assertTrue(context + ": reserved " + space.max + " beyond " + bound, space.max <= bound);
            assertEquals(context, 0, space.total);
            // a stop at the greatest token completes the ranges that end the ring
            assertEquals(context, 0, requestsFromTheGreatestToken.get());
            return returned;
        }

        /**
         * Reads through the range-read iterator with one replica plan in its first round, and runs {@code afterFirstRow}
         * when the first row is returned.
         *
         * @return the keys returned
         */
        List<DecoratedKey> readByRounds(Space space, Runnable afterFirstRow)
        {
            MergeIndex.space = space;
            BiPredicate<Message<?>, InetAddressAndPort> sink = answering();
            MessagingService.instance().outboundSink.add(sink);
            List<DecoratedKey> returned = new ArrayList<>();
            try (RangeCommandIterator iterator =
                 new EndpointGroupingRangeCommandIterator(CloseableIterator.wrap(plans.iterator()),
                                                          command(Integer.MAX_VALUE), 1, 1, plans.size(),
                                                          Dispatcher.RequestTime.forImmediateExecution(),
                                                          QueryInfoTracker.ReadTracker.NOOP))
            {
                while (iterator.hasNext())
                {
                    try (RowIterator partition = iterator.next())
                    {
                        if (returned.isEmpty())
                            afterFirstRow.run();
                        returned.add(partition.partitionKey());
                    }
                }
            }
            finally
            {
                MessagingService.instance().outboundSink.remove(sink);
            }
            return returned;
        }

        // answers the requests sent to the simulated nodes
        private BiPredicate<Message<?>, InetAddressAndPort> answering()
        {
            Set<InetAddressAndPort> simulated = new HashSet<>(nodes);
            return (message, to) -> {
                if (!simulated.contains(to))
                    return true;
                if (message.verb() == Verb.MULTI_RANGE_REQ)
                    onRangeRequest(message, to);
                else if (message.verb() == Verb.READ_REQ)
                    onPointRead(message, to);
                else
                    throw new AssertionError("Unexpected message " + message.verb());
                return false;
            };
        }

        private PartitionRangeReadCommand command(int limit)
        {
            AbstractReadCommandBuilder builder = Util.cmd(cfs).filterOn("v", Operator.EQ, MATCH);
            if (limit != Integer.MAX_VALUE)
                builder.withLimit(limit);
            return (PartitionRangeReadCommand) builder.build();
        }
    }

    private static final class Partitions extends AbstractUnfilteredPartitionIterator
    {
        private final TableMetadata metadata;
        private final Iterator<ImmutableBTreePartition> partitions;

        Partitions(TableMetadata metadata, List<ImmutableBTreePartition> partitions)
        {
            this.metadata = metadata;
            this.partitions = partitions.iterator();
        }

        @Override
        public TableMetadata metadata()
        {
            return metadata;
        }

        @Override
        public boolean hasNext()
        {
            return partitions.hasNext();
        }

        @Override
        public UnfilteredRowIterator next()
        {
            return partitions.next().unfilteredIterator();
        }
    }

    /** What goes wrong on a simulated node, from its request of a given number on. */
    private static final class Fault
    {
        enum Kind
        {
            // every request fails with the reason
            FAIL,
            // the answer to that request reports the whole ring not indexed
            NOT_INDEXED_ALL,
            // the answer to that request reports the first range asked not indexed
            NOT_INDEXED_FIRST,
            // the answer to that request reports the first range asked incomplete
            INCOMPLETE_FIRST
        }

        final Kind kind;
        final int atRequest;
        @Nullable
        final RequestFailureReason reason;

        Fault(Kind kind, int atRequest, @Nullable RequestFailureReason reason)
        {
            this.kind = kind;
            this.atRequest = atRequest;
            this.reason = reason;
        }

        @Override
        public String toString()
        {
            return kind + " from request " + atRequest + (reason == null ? "" : " with " + reason);
        }
    }

    /** A space of a given size that counts what is reserved. */
    private static final class Space implements Index.RowSpace
    {
        final long size;
        long total;
        long max;
        // nothing more can be reserved, as when other statements hold the rest of the space
        volatile boolean full;

        Space(long size)
        {
            this.size = size;
        }

        @Override
        public synchronized long reserveUpTo(long min, long wanted)
        {
            long free = full ? 0 : size - total;
            if (free < min)
                return 0;
            long got = Math.min(wanted, free);
            total += got;
            max = Math.max(max, total);
            return got;
        }

        @Override
        public synchronized void reserveAnyway(long bytes)
        {
            total += bytes;
            max = Math.max(max, total);
        }

        @Override
        public synchronized void release(long bytes)
        {
            total -= bytes;
            assertTrue("released more than reserved: " + total, total >= 0);
        }

        @Override
        public long maxPerStatement()
        {
            return size;
        }

        @Override
        public long maxWaitNanos()
        {
            return 0;
        }

        @Override
        public String name()
        {
            return "test_row_space";
        }
    }

    /**
     * An index whose plan reads with stop positions and replica filtering protection, as an index with stop positions
     * does, and records the results it is handed when asked.
     */
    public static final class MergeIndex extends StubIndex
    {
        static volatile Index.RowSpace space;
        static volatile boolean recordResults;
        static volatile boolean retries;
        // the plan refuses a result with incomplete sub-ranges, as a query with "strict": true
        static volatile boolean strict;
        static final List<Object[]> results = new CopyOnWriteArrayList<>();

        public MergeIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public void register(IndexRegistry registry)
        {
            registry.registerIndex(this, new Index.Group.Key(this), MergeGroup::new);
        }
    }

    private static final class MergeGroup extends StubIndexGroup
    {
        @Override
        public Index.QueryPlan queryPlanFor(RowFilter rowFilter)
        {
            Index index = getIndexes().iterator().next();
            for (RowFilter.Expression expression : rowFilter.expressions())
            {
                if (index.supportsExpression(expression))
                    return new MergePlan(index, index.getPostIndexQueryFilter(rowFilter));
            }
            return null;
        }

        private final class MergePlan extends StubQueryPlan
        {
            MergePlan(Index index, RowFilter postIndexFilter)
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
                return true;
            }

            @Override
            public boolean supportsReplicaFilteringProtection(RowFilter rowFilter)
            {
                return true;
            }

            @Override
            public Index.RowSpace rowSpace()
            {
                return MergeIndex.space;
            }

            @Override
            public boolean retriesPerRange()
            {
                return MergeIndex.retries;
            }

            @Override
            public int maxMovedAttempts()
            {
                // no attempt is moved for being slow, whatever pauses the machine makes
                return 0;
            }

            @Override
            @Nullable
            public RequestFailureReason onReadResult(InetAddressAndPort from, IndexReadResult result)
            {
                if (MergeIndex.recordResults)
                    MergeIndex.results.add(new Object[]{ from, result });
                return MergeIndex.strict && !result.incomplete.isEmpty() ? RequestFailureReason.INDEX_RANGE_INCOMPLETE
                                                                         : null;
            }
        }
    }
}
