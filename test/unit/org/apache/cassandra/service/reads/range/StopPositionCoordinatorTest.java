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

import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiPredicate;
import java.util.function.IntConsumer;
import java.util.function.IntPredicate;
import java.util.function.ToIntFunction;

import javax.annotation.Nullable;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.BufferDecoratedKey;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.partitions.ImmutableBTreePartition;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.OverloadedException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexReadResult;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.index.StubIndex;
import org.apache.cassandra.index.StubIndexGroup;
import org.apache.cassandra.locator.EndpointsForRange;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.net.ParamType;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.sensors.ActiveRequestSensors;
import org.apache.cassandra.sensors.Context;
import org.apache.cassandra.sensors.RequestSensors;
import org.apache.cassandra.sensors.RequestTracker;
import org.apache.cassandra.sensors.Type;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.reads.range.BatchedReplicaFilteringProtection.CompletionRead;
import org.apache.cassandra.service.reads.thresholds.CoordinatorWarnings;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.MonotonicClock;

import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_RANDOM_SEED;
import static org.apache.cassandra.service.reads.range.RowReservation.FLOOR;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * The coordinator of range reads with stop positions, over simulated replicas that answer in any order, may hold
 * different versions of a row, and stop at their limits.
 */
public class StopPositionCoordinatorTest extends CQLTester
{
    private static final int SMALL_ROW = 100;

    // the queued millis of the answers that the plan refuses
    private static final long REFUSED = 7;

    private ColumnFamilyStore cfs;
    private Sim sim;
    private RequestSensors sensorsBefore;

    @Before
    public void createIndexedTable()
    {
        StopIndex.space = null;
        StopIndex.retries = false;
        StopIndex.results.clear();
        sensorsBefore = RequestTracker.instance.get();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, p blob)");
        createIndex(String.format("CREATE CUSTOM INDEX ON %%s(v) USING '%s'", StopIndex.class.getName()));
        cfs = getCurrentColumnFamilyStore();
    }

    @After
    public void stopSim()
    {
        if (sim != null)
            sim.stop();
        StopIndex.space = null;
        RequestTracker.instance.set(sensorsBefore);
    }

    /**
     * Rows of every size, versions that differ between replicas, writes during the read, spaces from one request to
     * unbounded, one and three places per range: no row is lost, wrong, repeated or out of order, the space is passed
     * by at most one row per attempt and one byte limit per answer that will not be used, and nothing stays reserved.
     */
    @Test
    public void randomizedMerge() throws Throwable
    {
        long seed = TEST_RANDOM_SEED.getLong(System.nanoTime());
        logger.info("Seed {}: -D{}={} reproduces the data", seed, TEST_RANDOM_SEED.getKey(), seed);
        Random random = new Random(seed);
        for (int run = 0; run < 40; run++)
        {
            Config config = new Config();
            config.nodes = 1 + random.nextInt(5);
            config.tokensPerNode = random.nextBoolean() ? 1 : 16;
            config.rf = Math.min(config.nodes, 1 + random.nextInt(3));
            ConsistencyLevel[] levels = { ConsistencyLevel.ONE, ConsistencyLevel.QUORUM, ConsistencyLevel.ALL };
            config.consistency = levels[random.nextInt(levels.length)];
            config.keys = 50 + random.nextInt(300);
            config.largeRows = random.nextInt(3);
            config.missingVersions = random.nextBoolean();
            config.writesDuringRead = random.nextBoolean();
            long[] spaces = { FLOOR, 2 * FLOOR, 8 * FLOOR, 0 };
            long size = spaces[random.nextInt(spaces.length)];
            Space space = size == 0 ? null : new Space(size, size);
            String context = "seed " + seed + ", run " + run + ", " + config + ", space " + size;
            read(config, space, random.nextLong(), Integer.MAX_VALUE, context);
        }
    }

    /**
     * Keys share a few tokens, and replicas stop only between tokens: every key of a token is merged and returned
     * once, whatever the stops and the discards.
     */
    @Test
    public void keysSharingATokenAreMerged() throws Throwable
    {
        long seed = TEST_RANDOM_SEED.getLong(System.nanoTime());
        logger.info("Seed {}: -D{}={} reproduces the data", seed, TEST_RANDOM_SEED.getKey(), seed);
        Random random = new Random(seed);
        for (int run = 0; run < 20; run++)
        {
            Config config = new Config();
            config.nodes = 1 + random.nextInt(4);
            config.tokensPerNode = random.nextBoolean() ? 1 : 4;
            config.rf = Math.min(config.nodes, 1 + random.nextInt(3));
            config.consistency = random.nextBoolean() ? ConsistencyLevel.ONE : ConsistencyLevel.QUORUM;
            config.keys = 100 + random.nextInt(200);
            config.sharedTokens = 5 + random.nextInt(30);
            config.missingVersions = random.nextBoolean();
            config.largeRows = random.nextInt(2);
            config.maxVisited = 1 + random.nextInt(10);
            long size = random.nextBoolean() ? FLOOR : 4 * FLOOR;
            String context = "seed " + seed + ", run " + run + ", " + config + ", space " + size;
            read(config, new Space(size, size), random.nextLong(), Integer.MAX_VALUE, context);
        }
    }

    /**
     * A replica holds the space with rows after the frontier and a request in flight; the replica at the frontier
     * answers: rows of the first one are discarded, its answer in flight is ignored when it arrives, and the read
     * returns every row. The ignored answer carries a read warning that fails a read and a result that the plan
     * refuses: neither reaches the warnings or the plan, and the read does not fail.
     */
    @Test
    public void discardWhileAnAnswerIsInFlight() throws Throwable
    {
        readWithADiscardWhileAnAnswerIsInFlight(new Config(), () -> {});
        for (Object[] result : StopIndex.results)
            assertTrue(result[0] + " handed the ignored answer", ((IndexReadResult) result[1]).queuedMillis != REFUSED);
    }

    /**
     * The same read with sensors: the execution times of every answer, those ignored and those after the move back
     * included, are added once per replica when the read closes.
     */
    @Test
    public void sensorTimesOfAMoveBackCountEveryAnswerOnce() throws Throwable
    {
        ActiveRequestSensors sensors = trackSensors();
        Config config = new Config();
        config.answerTime = 1000;
        readWithADiscardWhileAnAnswerIsInFlight(config, () -> assertEquals(0, sensorValue(sensors), 0));
        assertEquals(sim.slowestReplicaTime(), sensorValue(sensors), 0);
    }

    /**
     * Two substitutes wait ahead of the frontier for a space of two requests: the space that the answer at the frontier
     * gives back is less than a request until its row is consumed, and no substitute takes it, although a substitute
     * may ask for less than the others. The attempt at the frontier is continued once its row is consumed.
     */
    @Test
    public void substitutesAheadDoNotTakeTheSpaceOfTheFrontier() throws Throwable
    {
        StopIndex.retries = true;
        Config config = new Config();
        config.nodes = 4;
        config.ringTokens = ringTokens();
        // the second node holds the places of two others
        config.rangeReplicas = new int[][]{ { 0 }, { 1, 2 }, { 1, 3 }, { 1, 3 }, { 1, 3 } };
        config.rowSize = 4000;
        config.matches = k -> true;
        config.maxVisited = 1;
        Space space = new Space(2 * FLOOR, 2 * FLOOR);
        StopIndex.space = space;
        sim = new Sim(config, new Random(17));
        sim.inline = true;
        sim.queueIf = (endpoint, sent) -> true;
        InetAddressAndPort frontier = sim.nodes.get(0);
        InetAddressAndPort failing = sim.nodes.get(1);
        InetAddressAndPort substitute = sim.nodes.get(2);
        StopPositionCoordinator coordinator = sim.coordinator(command(), Integer.MAX_VALUE);
        List<DecoratedKey> keys = new ArrayList<>();
        try
        {
            coordinator.start(true);
            assertEquals(Arrays.asList(frontier, failing), sim.queuedEndpoints());
            sim.fail(failing);
            assertEquals(4, coordinator.attemptCount());
            assertEquals(Arrays.asList(frontier, substitute), sim.queuedEndpoints());

            sim.deliver(frontier);
            assertEquals(Collections.singletonList(substitute), sim.queuedEndpoints());
            consume(coordinator, keys, 1);
            assertEquals(Arrays.asList(substitute, frontier), sim.queuedEndpoints());

            sim.queueIf = (endpoint, sent) -> false;
            sim.deliver(frontier);
            sim.deliver(substitute);
            consume(coordinator, keys, Integer.MAX_VALUE);
        }
        finally
        {
            coordinator.close();
        }
        assertEquals(new ArrayList<>(sim.expected().keySet()), keys);
        assertEquals(0, space.total);
    }

    /**
     * Rows that a replaced replica gave are discarded, for a row of its substitute that is larger than its request: the
     * substitute moves back with them, and reads them again.
     */
    @Test
    public void substituteReadsAgainTheDiscardedRowsOfTheReplicaItReplaced() throws Throwable
    {
        StopIndex.retries = true;
        Config config = new Config();
        config.nodes = 4;
        config.ringTokens = ringTokens();
        config.rangeReplicas = new int[][]{ { 0 }, { 1, 2 }, { 1, 2 }, { 1, 2 }, { 3 } };
        config.matches = k -> true;
        int answered = 10;
        List<DecoratedKey> all = new ArrayList<>();
        for (int k = 0; k < config.keys; k++)
        {
            DecoratedKey key = cfs.metadata().partitioner.decorateKey(ByteBufferUtil.bytes(k));
            if (key.getToken().compareTo(new LongToken(config.ringTokens[0])) > 0)
                all.add(key);
        }
        Collections.sort(all);
        // the first row of the substitute
        DecoratedKey large = all.get(answered);
        config.rowSizes = key -> key.equals(large) ? 300_000 : 4000;
        Space space = new Space(6 * FLOOR, 6 * FLOOR);
        StopIndex.space = space;
        sim = new Sim(config, new Random(18));
        sim.inline = true;
        sim.queueIf = (endpoint, sent) -> true;
        InetAddressAndPort frontier = sim.nodes.get(0);
        InetAddressAndPort failing = sim.nodes.get(1);
        InetAddressAndPort substitute = sim.nodes.get(2);
        StopPositionCoordinator coordinator = sim.coordinator(command(), Integer.MAX_VALUE);
        List<DecoratedKey> keys = new ArrayList<>();
        try
        {
            coordinator.start(true);
            config.maxVisited = 1;
            sim.deliver(sim.nodes.get(3));
            config.maxVisited = answered;
            sim.deliver(failing);
            sim.fail(failing);
            config.maxVisited = 1;
            sim.deliver(substitute);
            assertEquals(0, coordinator.discardedTokens());
            sim.deliver(frontier);
            assertTrue(coordinator.discardedTokens() > 0);

            config.maxVisited = Integer.MAX_VALUE;
            sim.queueIf = (endpoint, sent) -> false;
            for (InetAddressAndPort endpoint : sim.queuedEndpoints())
                sim.deliver(endpoint);
            consume(coordinator, keys, Integer.MAX_VALUE);
        }
        finally
        {
            coordinator.close();
        }
        assertEquals(new ArrayList<>(sim.expected().keySet()), keys);
        assertEquals(0, space.total);
    }

    /** The ends of four of five ranges, the first and the last ones a quarter of the ring each. */
    private static long[] ringTokens()
    {
        long quarter = Long.MAX_VALUE / 2;
        return new long[]{ -quarter, -quarter / 3, quarter / 3, quarter };
    }

    private static void consume(StopPositionCoordinator coordinator, List<DecoratedKey> keys, int count)
    {
        for (int i = 0; i < count && coordinator.hasNext(); i++)
        {
            try (RowIterator partition = coordinator.next())
            {
                keys.add(partition.partitionKey());
                partition.next();
            }
        }
    }

    private void readWithADiscardWhileAnAnswerIsInFlight(Config config, Runnable beforeClose) throws Throwable
    {
        config.nodes = 2;
        // the first node holds the first and the last range, the second node the range between them
        config.ringTokens = new long[]{ 0, Long.MAX_VALUE / 2 };
        config.keys = 400;
        config.rowSize = 10_000;
        config.matches = k -> true;
        config.maxVisited = 3;
        Space space = new Space(200 * 1024, 200 * 1024);
        StopIndex.space = space;
        sim = new Sim(config, new Random(11));
        sim.inline = true;
        InetAddressAndPort first = sim.nodes.get(0);
        InetAddressAndPort second = sim.nodes.get(1);
        // the first request of the first node and the third of the second one wait
        sim.queueIf = (endpoint, sent) -> endpoint.equals(first) ? sent == 1 : sent == 3;
        sim.refuseQueuedOf = second;
        StopPositionCoordinator coordinator = sim.coordinator(command(), Integer.MAX_VALUE);
        List<DecoratedKey> expected = new ArrayList<>(sim.expected().keySet());
        List<DecoratedKey> keys = new ArrayList<>();
        CoordinatorWarnings.init();
        try
        {
            coordinator.start(true);
            assertEquals(2, sim.pendingCount());
            assertEquals(0, coordinator.discardedTokens());

            sim.deliver(first);
            assertTrue(coordinator.discardedTokens() > 0);
            assertEquals(coordinator.discardedTokens(), coordinator.discardedWhileUnanswered());
            assertEquals(0, coordinator.ignoredAnswers());

            sim.deliver(second);
            assertEquals(1, coordinator.ignoredAnswers());
            assertEquals(0, sim.pendingCount());

            while (coordinator.hasNext())
            {
                try (RowIterator partition = coordinator.next())
                {
                    keys.add(partition.partitionKey());
                }
                assertAccounted("in flight", coordinator, space);
            }
            beforeClose.run();
        }
        finally
        {
            coordinator.close();
            CoordinatorWarnings.reset();
        }
        assertEquals(expected, keys);
        assertEquals(0, space.total);
    }

    /**
     * A page that ends before the attempts complete adds, for each replica, the execution times of all its answers.
     */
    @Test
    public void sensorTimesOfAPageStoppedAtItsLimit() throws Throwable
    {
        ActiveRequestSensors sensors = trackSensors();
        Config config = new Config();
        config.nodes = 3;
        config.tokensPerNode = 4;
        config.keys = 300;
        config.answerTime = 1000;
        sim = new Sim(config, new Random(13));
        sim.inline = true;
        StopPositionCoordinator coordinator = sim.coordinator(command(), 5);
        int returned = 0;
        try
        {
            coordinator.start(true);
            while (returned < 5 && coordinator.hasNext())
            {
                try (RowIterator partition = coordinator.next())
                {
                    returned++;
                }
            }
        }
        finally
        {
            coordinator.close();
        }
        assertEquals(5, returned);
        assertTrue(sim.visited + " visited", sim.visited < sim.onePass());
        assertTrue(sim.slowestReplicaTime() > 0);
        assertEquals(sim.slowestReplicaTime(), sensorValue(sensors), 0);
    }

    /**
     * A read of every row adds, for each replica, the execution times of all its answers.
     */
    @Test
    public void sensorTimesOfAFullRead() throws Throwable
    {
        ActiveRequestSensors sensors = trackSensors();
        Config config = new Config();
        config.nodes = 3;
        config.tokensPerNode = 4;
        config.rf = 2;
        config.consistency = ConsistencyLevel.QUORUM;
        config.keys = 300;
        config.answerTime = 1000;
        config.maxVisited = 20;
        read(config, new Space(4 * FLOOR, 4 * FLOOR), 14, Integer.MAX_VALUE, "sensors");
        assertTrue(sim.slowestReplicaTime() > 1000);
        assertEquals(sim.slowestReplicaTime(), sensorValue(sensors), 0);
    }

    private ActiveRequestSensors trackSensors()
    {
        ActiveRequestSensors sensors = new ActiveRequestSensors();
        sensors.registerSensor(Context.from(cfs.metadata()), Type.READ_EXECUTION_TIME);
        RequestTracker.instance.set(sensors);
        return sensors;
    }

    private double sensorValue(ActiveRequestSensors sensors)
    {
        return sensors.getSensor(Context.from(cfs.metadata()), Type.READ_EXECUTION_TIME).get().getValue();
    }

    /**
     * A consumer that lets every answer in flight arrive before it reads the next row: the rows emitted and not
     * consumed stay in the reservation, which stays within its bound.
     */
    @Test
    public void slowConsumerStaysWithinTheBound() throws Throwable
    {
        Config config = new Config();
        config.nodes = 3;
        config.tokensPerNode = 4;
        config.rf = 3;
        config.consistency = ConsistencyLevel.QUORUM;
        config.keys = 600;
        config.rowSize = 2000;
        Space space = new Space(4 * FLOOR, 4 * FLOOR);
        StopIndex.space = space;
        sim = new Sim(config, new Random(12));
        List<DecoratedKey> expected = new ArrayList<>(sim.expected().keySet());
        StopPositionCoordinator coordinator = sim.coordinator(command(), Integer.MAX_VALUE);
        List<DecoratedKey> keys = new ArrayList<>();
        try
        {
            coordinator.start(true);
            while (coordinator.hasNext())
            {
                try (RowIterator partition = coordinator.next())
                {
                    keys.add(partition.partitionKey());
                    sim.awaitIdle();
                    assertAccounted("slow consumer, partition open", coordinator, space);
                }
                sim.awaitIdle();
                assertAccounted("slow consumer, partition closed", coordinator, space);
            }
        }
        finally
        {
            coordinator.close();
        }
        assertEquals(expected, keys);
        assertEquals(0, space.total);
    }

    /**
     * The bytes in use are exactly those of the rows held, of the rows emitted and not consumed and of the byte limits
     * of the unanswered requests; they are reserved, and within the bound of the space.
     */
    private void assertAccounted(String context, StopPositionCoordinator coordinator, @Nullable Space space)
    {
        synchronized (coordinator)
        {
            long used = coordinator.usedBytes();
            if (used < 0)
                return;
            long accounted = coordinator.accountedBytes();
            assertEquals(context, accounted, used);
            if (space == null)
                return;
            long bound = space.size + (long) coordinator.endpoints() * sim.largestToken()
                         + (coordinator.ignoredAnswers() + 1L) * coordinator.firstByteLimit();
            assertTrue(context + ": " + accounted + " in use, " + space.total + " reserved",
                       accounted <= space.total);
            assertTrue(context + ": " + accounted + " in use beyond " + bound, accounted <= bound);
        }
    }

    /**
     * A space that holds one request only still lets the read end.
     */
    @Test
    public void endsWhenTheSpaceHoldsOneRequest() throws Throwable
    {
        Config config = new Config();
        config.nodes = 3;
        config.rf = 3;
        config.consistency = ConsistencyLevel.QUORUM;
        config.keys = 200;
        config.rowSize = 10 * 1024;
        Outcome outcome = read(config, new Space(FLOOR, FLOOR), 1, Integer.MAX_VALUE, "one request");
        assertTrue(outcome.coordinator.discardedTokens() > 0);
    }

    /**
     * A node that does not let the reservation grow: the read ends inside its first reservation.
     */
    @Test
    public void endsWhenTheReservationCannotGrow() throws Throwable
    {
        Config config = new Config();
        config.nodes = 4;
        config.tokensPerNode = 16;
        config.rf = 2;
        config.keys = 300;
        config.rowSize = 20 * 1024;
        Space space = new Space(100 * FLOOR, 100 * FLOOR);
        space.refuseGrowth = true;
        read(config, space, 2, Integer.MAX_VALUE, "no growth");
        assertEquals(1, space.grants);
    }

    /**
     * Ranges of very different sizes.
     */
    @Test
    public void skewedRanges() throws Throwable
    {
        Config config = new Config();
        config.nodes = 4;
        config.tokensPerNode = 4;
        config.rf = 2;
        config.consistency = ConsistencyLevel.QUORUM;
        config.keys = 400;
        config.skewed = true;
        read(config, new Space(2 * FLOOR, 2 * FLOOR), 3, Integer.MAX_VALUE, "skewed");
    }

    /**
     * A read that stops at its limit leaves nothing reserved.
     */
    @Test
    public void readStoppedAtALimit() throws Throwable
    {
        Config config = new Config();
        config.nodes = 3;
        config.tokensPerNode = 16;
        config.rf = 3;
        config.consistency = ConsistencyLevel.QUORUM;
        config.keys = 300;
        Space space = new Space(4 * FLOOR, 4 * FLOOR);
        read(config, space, 4, 17, "limit");
        assertEquals(0, space.total);
    }

    /**
     * A consumer that reads past the rows that the coordinator was asked for, as a limit on groups does to end its last
     * group, gets every row, instead of waiting for an answer that no replica was asked for.
     */
    @Test
    public void readPastTheRowsWanted() throws Throwable
    {
        for (ConsistencyLevel consistency : new ConsistencyLevel[]{ ConsistencyLevel.ONE, ConsistencyLevel.QUORUM })
        {
            Config config = new Config();
            config.nodes = 3;
            config.tokensPerNode = 4;
            config.rf = 3;
            config.consistency = consistency;
            Space space = new Space(4 * FLOOR, 4 * FLOOR);
            StopIndex.space = space;
            sim = new Sim(config, new Random(19));
            StopPositionCoordinator coordinator = sim.coordinator(command(), 10);
            List<DecoratedKey> keys = new ArrayList<>();
            try
            {
                coordinator.start(true);
                consume(coordinator, keys, Integer.MAX_VALUE);
            }
            finally
            {
                coordinator.close();
            }
            assertEquals(new ArrayList<>(sim.expected().keySet()), keys);
            assertTrue(keys.size() > 15);
            assertEquals(0, space.total);
            sim.stop();
        }
    }

    /**
     * A filter with no match and a small bound of documents visited per request: each replica makes one pass over
     * its ranges, whatever the number of tokens.
     */
    @Test
    public void filterWithNoMatchVisitsOnePass() throws Throwable
    {
        for (int tokens : new int[]{ 1, 16 })
        {
            for (ConsistencyLevel consistency : new ConsistencyLevel[]{ ConsistencyLevel.ONE, ConsistencyLevel.QUORUM })
            {
                Config config = new Config();
                config.nodes = 4;
                config.tokensPerNode = tokens;
                config.rf = 3;
                config.consistency = consistency;
                config.keys = 500;
                config.matches = k -> false;
                config.maxVisited = 7;
                Outcome outcome = read(config, new Space(4 * FLOOR, 4 * FLOOR), 5, Integer.MAX_VALUE,
                                       tokens + " tokens " + consistency);
                long onePass = outcome.sim.onePass();
                assertTrue(outcome.sim.visited + " visited for " + onePass, outcome.sim.visited <= 1.2 * onePass);
                assertTrue(outcome.sim.requests > outcome.coordinator.endpoints());
            }
        }
    }

    /**
     * After {@code close()} with requests unanswered nothing stays reserved, also once the answers arrive.
     */
    @Test
    public void nothingReservedAfterClose() throws Throwable
    {
        Config config = new Config();
        config.nodes = 3;
        config.rf = 3;
        config.consistency = ConsistencyLevel.QUORUM;
        config.keys = 100;
        Space space = new Space(8 * FLOOR, 8 * FLOOR);
        StopIndex.space = space;
        sim = new Sim(config, new Random(6));
        sim.hold = true;
        StopPositionCoordinator coordinator = sim.coordinator(command(), Integer.MAX_VALUE);
        coordinator.start(true);
        assertTrue(sim.pendingCount() > 0);
        assertTrue(space.total > 0);
        coordinator.close();
        assertEquals(0, space.total);
        sim.release();
        sim.awaitIdle();
        assertEquals(0, space.total);
    }

    /**
     * Less than the floor free on the node: nothing is sent. In the first round of a page the coordinator is
     * overloaded, so the client may try another one; in a later round, after requests of the statement were sent, the
     * read fails as overloaded.
     */
    @Test
    public void overloadedWhenTheFloorIsNotFree()
    {
        Config config = new Config();
        Space space = new Space(FLOOR - 1, FLOOR);
        space.waitNanos = 1_000_000;
        StopIndex.space = space;
        sim = new Sim(config, new Random(7));
        StopPositionCoordinator first = sim.coordinator(command(), Integer.MAX_VALUE);
        assertThatThrownBy(() -> first.start(true))
        .isInstanceOf(OverloadedException.class)
        .hasMessageContaining("test_row_space");
        first.close();

        StopPositionCoordinator later = sim.coordinator(command(), Integer.MAX_VALUE);
        assertThatThrownBy(() -> later.start(false))
        .isInstanceOfSatisfying(ReadFailureException.class,
                                e -> assertEquals(Collections.singleton(RequestFailureReason.INDEX_OVERLOADED),
                                                  new HashSet<>(e.failureReasonByEndpoint.values())));
        later.close();
        assertEquals(0, sim.requests);
        assertEquals(0, space.total);
    }

    /**
     * A failed request fails the read.
     */
    @Test
    public void failedRequestFailsTheRead()
    {
        Config config = new Config();
        config.nodes = 3;
        config.rf = 2;
        config.keys = 100;
        Space space = new Space(8 * FLOOR, 8 * FLOOR);
        StopIndex.space = space;
        sim = new Sim(config, new Random(8));
        sim.failAfter = 2;
        StopPositionCoordinator coordinator = sim.coordinator(command(), Integer.MAX_VALUE);
        coordinator.start(true);
        assertThatThrownBy(() -> {
            while (coordinator.hasNext())
                coordinator.next().close();
        }).isInstanceOfSatisfying(ReadFailureException.class,
                                  e -> assertTrue(e.failureReasonByEndpoint
                                                  .containsValue(RequestFailureReason.INDEX_NOT_AVAILABLE)));
        coordinator.close();
        assertEquals(0, space.total);
    }

    /**
     * Pages read one after the other, each from the last key of the previous one, return every row once.
     */
    @Test
    public void pagesToTheEnd() throws Throwable
    {
        Config config = new Config();
        config.nodes = 4;
        config.tokensPerNode = 16;
        config.rf = 3;
        config.consistency = ConsistencyLevel.QUORUM;
        config.keys = 300;
        config.missingVersions = true;
        Space space = new Space(2 * FLOOR, 2 * FLOOR);
        StopIndex.space = space;
        sim = new Sim(config, new Random(9));
        List<DecoratedKey> expected = new ArrayList<>(sim.expected().keySet());
        List<DecoratedKey> keys = new ArrayList<>();
        int pageSize = 23;
        DecoratedKey last = null;
        for (int pages = 0; pages <= expected.size() / pageSize + 1; pages++)
        {
            int read = 0;
            StopPositionCoordinator coordinator = sim.coordinator(command(), pageSize, sim.plansAfter(last));
            try
            {
                coordinator.start(true);
                while (read < pageSize && coordinator.hasNext())
                {
                    try (RowIterator partition = coordinator.next())
                    {
                        last = partition.partitionKey();
                        keys.add(last);
                        read++;
                    }
                }
            }
            finally
            {
                coordinator.close();
            }
            assertEquals(0, space.total);
            if (read < pageSize)
                break;
        }
        assertEquals(expected, keys);
    }

    /**
     * A replica that never answers makes the read time out at the deadline of the statement.
     */
    @Test
    public void readTimesOutWhenAReplicaNeverAnswers()
    {
        Config config = new Config();
        config.nodes = 2;
        config.rf = 1;
        config.keys = 50;
        Space space = new Space(4 * FLOOR, 4 * FLOOR);
        StopIndex.space = space;
        sim = new Sim(config, new Random(10));
        sim.hold = true;
        long timeout = DatabaseDescriptor.getRangeRpcTimeout(TimeUnit.NANOSECONDS);
        long started = MonotonicClock.Global.preciseTime.now() - timeout + TimeUnit.MILLISECONDS.toNanos(200);
        StopPositionCoordinator coordinator = new StopPositionCoordinator(command(), sim.plansAfter(null),
                                                                          Integer.MAX_VALUE, 0, sim,
                                                                          new Dispatcher.RequestTime(started),
                                                                          QueryInfoTracker.ReadTracker.NOOP,
                                                                          ranges -> {}, Clock.Global::nanoTime);
        try
        {
            coordinator.start(true);
            assertThatThrownBy(coordinator::hasNext).isInstanceOf(ReadTimeoutException.class);
        }
        finally
        {
            coordinator.close();
        }
        assertEquals(0, space.total);
    }

    /**
     * Failures that are all timeouts end the read as a timeout, which counts the places that answered, at most those
     * the level waits for.
     */
    @Test
    public void timedOutRequestsTimeOutTheRead()
    {
        Config config = new Config();
        config.nodes = 3;
        config.rf = 3;
        config.consistency = ConsistencyLevel.QUORUM;
        config.keys = 100;
        config.maxVisited = 5;
        Space space = new Space(8 * FLOOR, 8 * FLOOR);
        StopIndex.space = space;
        sim = new Sim(config, new Random(13));
        sim.failAfter = 4;
        sim.failure = RequestFailureReason.TIMEOUT;
        StopPositionCoordinator coordinator = sim.coordinator(command(), Integer.MAX_VALUE);
        coordinator.start(true);
        assertThatThrownBy(() -> {
            while (coordinator.hasNext())
                coordinator.next().close();
        }).isInstanceOfSatisfying(ReadTimeoutException.class, e -> assertTrue(e.received <= e.blockFor));
        coordinator.close();
        assertEquals(0, space.total);
    }

    /**
     * A send that throws at the start closes the coordinator: nothing stays reserved.
     */
    @Test
    public void failedStartReservesNothing()
    {
        Config config = new Config();
        config.nodes = 2;
        config.rf = 2;
        config.keys = 10;
        Space space = new Space(8 * FLOOR, 8 * FLOOR);
        StopIndex.space = space;
        sim = new Sim(config, new Random(14));
        sim.throwOnSend = true;
        StopPositionCoordinator coordinator = sim.coordinator(command(), Integer.MAX_VALUE);
        assertThatThrownBy(() -> coordinator.start(true)).isInstanceOf(IllegalStateException.class);
        assertEquals(0, space.total);
    }

    /**
     * The sub-ranges that a replica reports are cut to the ranges that its request asked.
     */
    @Test
    public void resultIsIntersectedWithTheRangesAsked()
    {
        AbstractBounds<PartitionPosition> first = Range.makeRowRange(token(0), token(100));
        AbstractBounds<PartitionPosition> second = Range.makeRowRange(token(200), token(300));
        Range<Token> joined = new Range<>(token(50), token(250));
        Range<Token> outside = new Range<>(token(120), token(180));
        IndexReadResult result = new IndexReadResult(token(260), Arrays.asList(joined, outside),
                                                     Collections.singletonList(new Range<>(token(90), token(400))), 1);

        IndexReadResult kept = StopPositionCoordinator.intersect(result, Arrays.asList(first, second));

        assertEquals(token(260), kept.stopPosition);
        assertEquals(1, kept.queuedMillis);
        assertEquals(Arrays.asList(new Range<>(token(50), token(100)), new Range<>(token(200), token(250))),
                     kept.notIndexed);
        // the incomplete part inside a part not indexed is dropped
        assertEquals(Collections.singletonList(new Range<>(token(200), token(300))), kept.incomplete);

        // a range that starts at a key keeps the token of that key
        DecoratedKey key = Murmur3Partitioner.instance.decorateKey(ByteBufferUtil.bytes(1));
        long keyToken = key.getToken().getLongValue();
        AbstractBounds<PartitionPosition> fromKey = AbstractBounds.bounds(key, true,
                                                                          token(keyToken + 10).maxKeyBound(), true);
        Range<Token> ring = new Range<>(token(Long.MIN_VALUE), token(Long.MIN_VALUE));
        IndexReadResult everything = new IndexReadResult(null, Collections.singletonList(ring),
                                                         Collections.emptyList(), 0);
        assertEquals(Collections.singletonList(new Range<>(token(keyToken - 1), token(keyToken + 10))),
                     StopPositionCoordinator.intersect(everything, Collections.singletonList(fromKey)).notIndexed);
    }

    private static LongToken token(long value)
    {
        return new LongToken(value);
    }

    private PartitionRangeReadCommand command()
    {
        return (PartitionRangeReadCommand) Util.cmd(cfs).filterOn("v", Operator.EQ, 0).build();
    }

    private static final class Outcome
    {
        final StopPositionCoordinator coordinator;
        final Sim sim;

        Outcome(StopPositionCoordinator coordinator, Sim sim)
        {
            this.coordinator = coordinator;
            this.sim = sim;
        }
    }

    /**
     * Reads the whole ring, or the given rows, and checks what the coordinator returned and reserved.
     */
    private Outcome read(Config config, Space space, long seed, int limit, String context) throws Throwable
    {
        if (sim != null)
            sim.stop();
        StopIndex.space = space;
        sim = new Sim(config, new Random(seed));
        Map<DecoratedKey, Long> atStart = sim.expected();
        AtomicInteger completedRanges = new AtomicInteger();
        StopPositionCoordinator coordinator = sim.coordinator(command(), limit, completedRanges::addAndGet);
        List<DecoratedKey> keys = new ArrayList<>();
        try
        {
            coordinator.start(true);
            while (keys.size() < limit && coordinator.hasNext())
            {
                try (RowIterator partition = coordinator.next())
                {
                    assertAccounted(context, coordinator, space);
                    DecoratedKey key = partition.partitionKey();
                    assertTrue(context + ": " + key + " after " + keys,
                               keys.isEmpty() || keys.get(keys.size() - 1).compareTo(key) < 0);
                    keys.add(key);
                    assertTrue(context + ": " + key + " does not match", config.matches.test(sim.keyValue(key)));
                    Row row = partition.next();
                    long timestamp = row.primaryKeyLivenessInfo().timestamp();
                    assertTrue(context + ": " + key + " was never written at " + timestamp,
                               sim.written(key).contains(timestamp));
                    Long newestAtStart = atStart.get(key);
                    if (newestAtStart != null)
                        assertTrue(context + ": " + key + " older than at the start", timestamp >= newestAtStart);
                    else
                        assertTrue(context + ": " + key + " was not there at the start", config.writesDuringRead);
                    assertFalse(partition.hasNext());
                }
            }
            if (limit == Integer.MAX_VALUE)
            {
                assertTrue(context + ": missing " + missing(atStart, keys), keys.containsAll(atStart.keySet()));
                assertEquals(context, coordinator.vnodeRanges(), completedRanges.get());
            }
            else
            {
                List<DecoratedKey> first = new ArrayList<>(new TreeSet<>(atStart.keySet()));
                if (!config.writesDuringRead)
                    assertEquals(context, first.subList(0, Math.min(limit, first.size())), keys);
            }
            if (space != null)
            {
                long bound = space.size + (long) coordinator.endpoints() * sim.largestToken()
                             + (coordinator.ignoredAnswers() + 1L) * coordinator.firstByteLimit();
                assertTrue(context + ": reserved " + space.max + " beyond " + bound, space.max <= bound);
            }
        }
        catch (Throwable t)
        {
            throw new AssertionError(context, t);
        }
        finally
        {
            coordinator.close();
        }
        if (space != null)
            assertEquals(context, 0, space.total);
        return new Outcome(coordinator, sim);
    }

    private static List<DecoratedKey> missing(Map<DecoratedKey, Long> expected, List<DecoratedKey> keys)
    {
        List<DecoratedKey> missing = new ArrayList<>(expected.keySet());
        missing.removeAll(keys);
        return missing;
    }

    private static final class Config
    {
        int nodes = 1;
        int tokensPerNode = 1;
        int rf = 1;
        ConsistencyLevel consistency = ConsistencyLevel.ONE;
        int keys = 100;
        int rowSize = SMALL_ROW;
        // 0: none, 1: some rows larger than the floor, 2: some rows larger than the whole space
        int largeRows;
        boolean missingVersions;
        boolean writesDuringRead;
        boolean skewed;
        IntPredicate matches = k -> k % 3 != 0;
        int maxVisited = Integer.MAX_VALUE;
        // the tokens of the nodes, one each, instead of random ones
        @Nullable
        long[] ringTokens;
        // the replicas of each range between the tokens, by the index of their node, instead of those after its end
        @Nullable
        int[][] rangeReplicas;
        // the size of the row of each key, instead of the one of all
        @Nullable
        ToIntFunction<DecoratedKey> rowSizes;
        // the number of tokens that the keys share, or 0 for the tokens of their partitioner
        int sharedTokens;
        // the execution time that each answer reports, or 0 for none
        double answerTime;

        @Override
        public String toString()
        {
            return nodes + " nodes, " + tokensPerNode + " tokens, rf " + rf + ", " + consistency + ", " + keys
                   + " keys, large rows " + largeRows + ", missing versions " + missingVersions + ", writes "
                   + writesDuringRead + ", skewed " + skewed + ", shared tokens " + sharedTokens;
        }
    }

    /**
     * Simulated replicas and the network between them and the coordinator.
     */
    private final class Sim implements StopPositionCoordinator.Transport
    {
        private final Config config;
        private final Random random;
        private final TableMetadata metadata;
        private final List<InetAddressAndPort> nodes = new ArrayList<>();
        private final List<ReplicaPlan.ForRangeRead> plans = new ArrayList<>();
        private final Map<InetAddressAndPort, TreeMap<DecoratedKey, ImmutableBTreePartition>> data = new HashMap<>();
        private final Map<DecoratedKey, List<Long>> written = new HashMap<>();
        private final Map<DecoratedKey, Integer> values = new HashMap<>();
        private final List<Object[]> pending = new ArrayList<>();
        private final Thread network;
        private volatile boolean running = true;
        volatile boolean hold;
        // answers on the thread that sends, except the requests to queue, given by their endpoint and their number
        boolean inline;
        BiPredicate<InetAddressAndPort, Integer> queueIf = (endpoint, sent) -> false;
        // the endpoint whose queued answers carry a read warning that fails a read and a result the plan refuses
        @Nullable
        InetAddressAndPort refuseQueuedOf;
        private final Map<InetAddressAndPort, Double> answerTimes = new HashMap<>();
        private final Map<InetAddressAndPort, Integer> sentTo = new HashMap<>();
        private final List<Object[]> queued = new ArrayList<>();
        int failAfter = -1;
        RequestFailureReason failure = RequestFailureReason.INDEX_NOT_AVAILABLE;
        boolean throwOnSend;
        int requests;
        long visited;
        private int answering;
        private long timestamp = 1000;
        private long largestRow;

        Sim(Config config, Random random)
        {
            this.config = config;
            this.random = random;
            this.metadata = cfs.metadata();
            buildRing();
            writeData();
            network = new Thread(this::deliver, "simulated network");
            network.setDaemon(true);
            network.start();
        }

        StopPositionCoordinator coordinator(PartitionRangeReadCommand command, int rowsWanted)
        {
            return coordinator(command, rowsWanted, ranges -> {});
        }

        StopPositionCoordinator coordinator(PartitionRangeReadCommand command, int rowsWanted,
                                            List<ReplicaPlan.ForRangeRead> plans)
        {
            return coordinator(command, rowsWanted, plans, ranges -> {});
        }

        StopPositionCoordinator coordinator(PartitionRangeReadCommand command, int rowsWanted,
                                            IntConsumer onRangesComplete)
        {
            return coordinator(command, rowsWanted, plans, onRangesComplete);
        }

        StopPositionCoordinator coordinator(PartitionRangeReadCommand command, int rowsWanted,
                                            List<ReplicaPlan.ForRangeRead> plans, IntConsumer onRangesComplete)
        {
            long expectedBytes = rowsWanted == Integer.MAX_VALUE ? 0 : rowsWanted * 200L;
            return new StopPositionCoordinator(command, plans, rowsWanted, expectedBytes, this,
                                               Dispatcher.RequestTime.forImmediateExecution(),
                                               QueryInfoTracker.ReadTracker.NOOP, onRangesComplete,
                                               Clock.Global::nanoTime);
        }

        private void buildRing()
        {
            for (int i = 0; i < config.nodes; i++)
            {
                try
                {
                    nodes.add(InetAddressAndPort.getByAddress(new byte[]{ 127, 1, 0, (byte) (i + 1) }));
                }
                catch (UnknownHostException e)
                {
                    throw new AssertionError(e);
                }
            }
            TreeMap<Long, InetAddressAndPort> ring = new TreeMap<>();
            for (int n = 0; config.ringTokens != null && n < nodes.size(); n++)
                ring.put(config.ringTokens[n], nodes.get(n));
            for (int n = 0; config.ringTokens == null && n < nodes.size(); n++)
            {
                InetAddressAndPort node = nodes.get(n);
                for (int t = 0; t < config.tokensPerNode; t++)
                {
                    long token = config.skewed ? random.nextInt(1 << 20) * 1000L : random.nextLong();
                    if (token != Long.MIN_VALUE)
                        ring.put(token, node);
                }
            }
            List<Long> tokens = new ArrayList<>(ring.keySet());
            Keyspace keyspace = Keyspace.open(KEYSPACE);
            Token minimum = Murmur3Partitioner.instance.getMinimumToken();
            for (int i = 0; i <= tokens.size(); i++)
            {
                Token left = i == 0 ? minimum : token(tokens.get(i - 1));
                Token right = i == tokens.size() ? minimum : token(tokens.get(i));
                int owner = i == tokens.size() ? 0 : i;
                List<InetAddressAndPort> replicas = new ArrayList<>();
                for (int j = 0; config.rangeReplicas != null && j < config.rangeReplicas[i].length; j++)
                    replicas.add(nodes.get(config.rangeReplicas[i][j]));
                for (int j = 0; config.rangeReplicas == null && replicas.size() < config.rf; j++)
                {
                    InetAddressAndPort node = ring.get(tokens.get((owner + j) % tokens.size()));
                    if (!replicas.contains(node))
                        replicas.add(node);
                }
                Range<Token> range = new Range<>(left, right);
                Replica[] all = new Replica[replicas.size()];
                for (int r = 0; r < all.length; r++)
                    all[r] = Replica.fullReplica(replicas.get(r), range);
                int places = config.consistency == ConsistencyLevel.ONE ? 1
                             : config.consistency == ConsistencyLevel.ALL ? config.rf : config.rf / 2 + 1;
                EndpointsForRange candidates = EndpointsForRange.of(all);
                EndpointsForRange contacts = EndpointsForRange.of(Arrays.copyOf(all, places));
                plans.add(new ReplicaPlan.ForRangeRead(keyspace, keyspace.getReplicationStrategy(), config.consistency,
                                                       Range.makeRowRange(range), candidates, contacts, 1));
            }
        }

        /**
         * @return the ranges after the given key, the first one cut at it, or all of them
         */
        List<ReplicaPlan.ForRangeRead> plansAfter(@Nullable DecoratedKey start)
        {
            if (start == null)
                return plans;
            List<ReplicaPlan.ForRangeRead> after = new ArrayList<>();
            for (ReplicaPlan.ForRangeRead plan : plans)
            {
                AbstractBounds<PartitionPosition> range = plan.range();
                if (range.contains(start))
                {
                    after.add(new ReplicaPlan.ForRangeRead(plan.keyspace(), plan.replicationStrategy(),
                                                           plan.consistencyLevel(),
                                                           new Range<>(start, range.right),
                                                           plan.readCandidates(), plan.contacts(), 1));
                }
                else if (!after.isEmpty())
                {
                    after.add(plan);
                }
            }
            return after;
        }

        private void writeData()
        {
            long[] shared = new long[config.sharedTokens];
            for (int i = 0; i < shared.length; i++)
                shared[i] = random.nextLong() >>> 1;
            for (int k = 0; k < config.keys; k++)
            {
                DecoratedKey key = shared.length == 0
                                   ? metadata.partitioner.decorateKey(ByteBufferUtil.bytes(k))
                                   : new BufferDecoratedKey(new LongToken(shared[k % shared.length]),
                                                            ByteBufferUtil.bytes(k));
                values.put(key, k);
                for (InetAddressAndPort replica : replicasOf(key))
                {
                    if (config.missingVersions && random.nextInt(4) == 0)
                        continue;
                    write(replica, key);
                }
            }
        }

        private List<InetAddressAndPort> replicasOf(DecoratedKey key)
        {
            for (ReplicaPlan.ForRangeRead plan : plans)
            {
                if (plan.range().contains(key))
                {
                    List<InetAddressAndPort> replicas = new ArrayList<>();
                    for (Replica replica : plan.readCandidates())
                        replicas.add(replica.endpoint());
                    return replicas;
                }
            }
            throw new AssertionError(key);
        }

        private List<InetAddressAndPort> placesOf(DecoratedKey key)
        {
            for (ReplicaPlan.ForRangeRead plan : plans)
            {
                if (plan.range().contains(key))
                {
                    List<InetAddressAndPort> places = new ArrayList<>();
                    for (Replica replica : plan.contacts())
                        places.add(replica.endpoint());
                    return places;
                }
            }
            throw new AssertionError(key);
        }

        private synchronized void write(InetAddressAndPort replica, DecoratedKey key)
        {
            long ts = timestamp += 1 + random.nextInt(3);
            int size = config.rowSizes == null ? config.rowSize : config.rowSizes.applyAsInt(key);
            if (config.largeRows > 0 && random.nextInt(10) == 0)
                size = config.largeRows == 1 ? (int) FLOOR + random.nextInt(20_000) : (int) (8 * FLOOR + 1);
            Row row = new RowUpdateBuilder(metadata, ts, key.getKey())
                      .add("v", 0)
                      .add("p", ByteBuffer.allocate(size))
                      .build()
                      .getPartitionUpdate(metadata)
                      .lastRow();
            // the key as given, which may have a token that its bytes do not have
            PartitionUpdate update = PartitionUpdate.singleRowUpdate(metadata, key, row);
            ImmutableBTreePartition partition = ImmutableBTreePartition.create(update.unfilteredIterator());
            data.computeIfAbsent(replica, r -> new TreeMap<>()).put(key, partition);
            written.computeIfAbsent(key, k -> new ArrayList<>()).add(ts);
            largestRow = Math.max(largestRow, partition.lastRow().dataSize());
        }

        /**
         * @return the most bytes of the rows of one token on one replica: a replica stops only between tokens
         */
        synchronized long largestToken()
        {
            long largest = largestRow;
            for (TreeMap<DecoratedKey, ImmutableBTreePartition> local : data.values())
            {
                Token token = null;
                long bytes = 0;
                for (Map.Entry<DecoratedKey, ImmutableBTreePartition> entry : local.entrySet())
                {
                    if (!entry.getKey().getToken().equals(token))
                    {
                        token = entry.getKey().getToken();
                        bytes = 0;
                    }
                    bytes += entry.getValue().lastRow().dataSize();
                    largest = Math.max(largest, bytes);
                }
            }
            return largest;
        }

        synchronized List<Long> written(DecoratedKey key)
        {
            return new ArrayList<>(written.getOrDefault(key, Collections.emptyList()));
        }

        int keyValue(DecoratedKey key)
        {
            return values.get(key);
        }

        /**
         * @return the keys that match, with the newest timestamp that their places hold
         */
        synchronized Map<DecoratedKey, Long> expected()
        {
            Map<DecoratedKey, Long> expected = new TreeMap<>();
            for (Map.Entry<DecoratedKey, Integer> key : values.entrySet())
            {
                if (!config.matches.test(key.getValue()))
                    continue;
                for (InetAddressAndPort place : placesOf(key.getKey()))
                {
                    ImmutableBTreePartition partition = data.getOrDefault(place, new TreeMap<>()).get(key.getKey());
                    if (partition == null)
                        continue;
                    long ts = partition.lastRow().primaryKeyLivenessInfo().timestamp();
                    expected.merge(key.getKey(), ts, Math::max);
                }
            }
            return expected;
        }

        /**
         * @return the documents that one pass over the ranges of every place reads
         */
        synchronized long onePass()
        {
            long documents = 0;
            for (ReplicaPlan.ForRangeRead plan : plans)
            {
                for (Replica place : plan.contacts())
                {
                    for (DecoratedKey key : data.getOrDefault(place.endpoint(), new TreeMap<>()).keySet())
                    {
                        if (plan.range().contains(key))
                            documents++;
                    }
                }
            }
            return documents;
        }

        @Override
        public void sendCompletion(StopPositionCoordinator sender, CompletionRead read,
                                   StopPositionCoordinator.Attempt attempt)
        {
            throw new AssertionError("a completion read");
        }

        @Override
        public synchronized void send(StopPositionCoordinator coordinator, StopPositionCoordinator.Request request)
        {
            if (throwOnSend)
                throw new IllegalStateException("simulated failure to send");
            requests++;
            if (!inline)
            {
                pending.add(new Object[]{ coordinator, request });
                notifyAll();
                return;
            }
            int sent = sentTo.merge(request.endpoint(), 1, Integer::sum);
            if (queueIf.test(request.endpoint(), sent))
                queued.add(new Object[]{ coordinator, request });
            else
                answer(coordinator, request);
        }

        /**
         * Answers the queued request to the endpoint.
         */
        void deliver(InetAddressAndPort endpoint)
        {
            Object[] next = takeQueued(endpoint);
            answer((StopPositionCoordinator) next[0], (StopPositionCoordinator.Request) next[1],
                   endpoint.equals(refuseQueuedOf));
        }

        /**
         * Fails the queued request to the endpoint.
         */
        void fail(InetAddressAndPort endpoint)
        {
            Object[] next = takeQueued(endpoint);
            ((StopPositionCoordinator) next[0]).onFailure((StopPositionCoordinator.Request) next[1], endpoint, failure);
        }

        private synchronized Object[] takeQueued(InetAddressAndPort endpoint)
        {
            Object[] next = null;
            for (Object[] request : queued)
            {
                if (((StopPositionCoordinator.Request) request[1]).endpoint().equals(endpoint))
                    next = request;
            }
            assertTrue(endpoint + " has no queued request", next != null);
            queued.remove(next);
            return next;
        }

        /**
         * @return the endpoints that have a queued request, in the order they were sent
         */
        synchronized List<InetAddressAndPort> queuedEndpoints()
        {
            List<InetAddressAndPort> endpoints = new ArrayList<>();
            for (Object[] request : queued)
                endpoints.add(((StopPositionCoordinator.Request) request[1]).endpoint());
            return endpoints;
        }

        /**
         * @return the most execution time that the answers of one replica reported
         */
        synchronized double slowestReplicaTime()
        {
            double slowest = 0;
            for (double time : answerTimes.values())
                slowest = Math.max(slowest, time);
            return slowest;
        }

        synchronized int pendingCount()
        {
            return pending.size() + queued.size();
        }

        synchronized void release()
        {
            hold = false;
            notifyAll();
        }

        synchronized void awaitIdle() throws InterruptedException
        {
            while (!pending.isEmpty() || answering > 0)
                wait(100);
        }

        void stop()
        {
            running = false;
            synchronized (this)
            {
                notifyAll();
            }
        }

        private void deliver()
        {
            while (running)
            {
                Object[] next;
                synchronized (this)
                {
                    if (pending.isEmpty() || hold)
                    {
                        try
                        {
                            wait(100);
                        }
                        catch (InterruptedException e)
                        {
                            return;
                        }
                        continue;
                    }
                    next = pending.remove(random.nextInt(pending.size()));
                    answering++;
                }
                try
                {
                    answer((StopPositionCoordinator) next[0], (StopPositionCoordinator.Request) next[1]);
                }
                finally
                {
                    synchronized (this)
                    {
                        answering--;
                        notifyAll();
                    }
                }
            }
        }

        private void answer(StopPositionCoordinator coordinator, StopPositionCoordinator.Request request)
        {
            answer(coordinator, request, false);
        }

        private void answer(StopPositionCoordinator coordinator, StopPositionCoordinator.Request request,
                            boolean refused)
        {
            if (config.writesDuringRead && random.nextInt(3) == 0)
            {
                List<DecoratedKey> keys = new ArrayList<>(values.keySet());
                DecoratedKey key = keys.get(random.nextInt(keys.size()));
                List<InetAddressAndPort> replicas = replicasOf(key);
                write(replicas.get(random.nextInt(replicas.size())), key);
            }

            List<List<ImmutableBTreePartition>> rowsByRange = new ArrayList<>();
            Token stop = null;
            Token previous = null;
            boolean stopped = false;
            long rows = 0;
            long bytes = 0;
            int visitedNow = 0;
            synchronized (this)
            {
                if (failAfter >= 0 && requests > failAfter)
                {
                    coordinator.onFailure(request, request.endpoint(), failure);
                    return;
                }
                TreeMap<DecoratedKey, ImmutableBTreePartition> local = data.getOrDefault(request.endpoint(),
                                                                                         new TreeMap<>());
                for (AbstractBounds<PartitionPosition> bounds : request.bounds())
                {
                    List<ImmutableBTreePartition> answered = new ArrayList<>();
                    rowsByRange.add(answered);
                    if (stopped)
                        continue;
                    for (Map.Entry<DecoratedKey, ImmutableBTreePartition> entry : local.entrySet())
                    {
                        DecoratedKey key = entry.getKey();
                        if (!bounds.contains(key))
                            continue;
                        Token token = key.getToken();
                        if (previous != null && !token.equals(previous)
                            && (rows >= request.limits.rowLimit || bytes >= request.limits.byteLimit
                                || visitedNow >= config.maxVisited))
                        {
                            stopped = true;
                            stop = previous;
                            break;
                        }
                        visitedNow++;
                        if (config.matches.test(values.get(key)))
                        {
                            answered.add(entry.getValue());
                            rows++;
                            bytes += entry.getValue().lastRow().dataSize();
                        }
                        previous = token;
                    }
                }
                visited += visitedNow;
                if (config.answerTime > 0)
                {
                    // as the callback of the answer does, before the answer is taken
                    request.attempt.accumulateExecutionTime(Context.from(metadata), Type.READ_EXECUTION_TIME,
                                                            config.answerTime);
                    answerTimes.merge(request.endpoint(), config.answerTime, Double::sum);
                }
            }
            IndexReadResult result = new IndexReadResult(stop, Collections.emptyList(), Collections.emptyList(),
                                                         refused ? REFUSED : 0);
            Map<ParamType, Object> params = new EnumMap<>(ParamType.class);
            params.put(ParamType.INDEX_READ_RESULT, result);
            if (refused)
                params.put(ParamType.TOMBSTONE_FAIL, 1000);
            coordinator.onAnswer(request, request.endpoint(), params, rowsByRange);
        }
    }

    /**
     * A space of a given size, which counts what it reserved and can refuse to grow.
     */
    static final class Space implements Index.RowSpace
    {
        final long size;
        final long maxPerStatement;
        volatile long waitNanos;
        volatile boolean refuseGrowth;
        long total;
        long max;
        int grants;

        Space(long size, long maxPerStatement)
        {
            this.size = size;
            this.maxPerStatement = maxPerStatement;
        }

        @Override
        public synchronized long reserveUpTo(long min, long wanted)
        {
            if (refuseGrowth && grants > 0)
                return 0;
            long free = size - total;
            if (free < min)
                return 0;
            long got = Math.min(wanted, free);
            total += got;
            grants++;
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
            assert total >= 0 : total;
        }

        @Override
        public long maxPerStatement()
        {
            return maxPerStatement;
        }

        @Override
        public long maxWaitNanos()
        {
            return waitNanos;
        }

        @Override
        public String name()
        {
            return "test_row_space";
        }
    }

    /**
     * An index whose plan reads with stop positions from the space of the test.
     */
    public static final class StopIndex extends StubIndex
    {
        static volatile Index.RowSpace space;
        static volatile boolean retries;
        // the endpoints and the results handed to the plan
        static final List<Object[]> results = new CopyOnWriteArrayList<>();

        public StopIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public void register(IndexRegistry registry)
        {
            registry.registerIndex(this, new Index.Group.Key(this), StopGroup::new);
        }
    }

    private static final class StopGroup extends StubIndexGroup
    {
        @Override
        public Index.QueryPlan queryPlanFor(RowFilter rowFilter)
        {
            Index index = getIndexes().iterator().next();
            for (RowFilter.Expression expression : rowFilter.expressions())
            {
                if (index.supportsExpression(expression))
                    return new StopPlan(index, index.getPostIndexQueryFilter(rowFilter));
            }
            return null;
        }

        private final class StopPlan extends StubQueryPlan
        {
            StopPlan(Index index, RowFilter postIndexFilter)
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
                return false;
            }

            @Override
            public Index.RowSpace rowSpace()
            {
                return StopIndex.space;
            }

            @Override
            public boolean retriesPerRange()
            {
                return StopIndex.retries;
            }

            @Override
            public int maxMovedAttempts()
            {
                // no attempt is moved for being slow, whatever pauses the machine makes
                return 0;
            }

            @Override
            public RequestFailureReason onReadResult(InetAddressAndPort from, IndexReadResult result)
            {
                StopIndex.results.add(new Object[]{ from, result });
                return result.queuedMillis == REFUSED ? RequestFailureReason.INDEX_RANGE_INCOMPLETE : null;
            }
        }
    }
}
