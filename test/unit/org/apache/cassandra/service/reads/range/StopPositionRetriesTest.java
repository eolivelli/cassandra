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
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Delayed;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.ToIntFunction;
import javax.annotation.Nullable;

import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.Operator;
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
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.reads.range.BatchedReplicaFilteringProtection.CompletionRead;
import org.apache.cassandra.service.reads.range.StopPositionCoordinator.Request;
import org.apache.cassandra.service.reads.range.StopPositionRules.Rule;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.ByteBufferUtil;

import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_RANDOM_SEED;
import static org.apache.cassandra.service.reads.range.RowReservation.FLOOR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * The retries of the coordinator of range reads with stop positions, over simulated replicas that fail, report ranges,
 * answer late or never. Everything runs on the thread of the test, with a clock that only the test moves: a seed
 * replays the same schedule. The plan has no replica filtering protection, which would read a lost row again.
 */
public class StopPositionRetriesTest extends CQLTester
{
    // many more requests than any read here needs
    private static final int MOST_REQUESTS = 30_000;
    private static final int LARGE_ROW = 300_000;

    private ColumnFamilyStore cfs;

    @Before
    public void createIndexedTable()
    {
        RetriesIndex.strict = false;
        RetriesIndex.maxMoved = 2;
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, p blob)");
        createIndex(String.format("CREATE CUSTOM INDEX ON %%s(v) USING '%s'", RetriesIndex.class.getName()));
        cfs = getCurrentColumnFamilyStore();
    }

    /** Why a read may end without its rows, although it retries. */
    private enum Excuse
    {
        /** A range has fewer replicas able to answer than the level reads. */
        TOO_FEW_REPLICAS,
        /** Every replica of a range was asked: a healthy one can have lost its place to another that failed later. */
        SPARE_USED,
        /** More replicas are silent than a read may replace. */
        TOO_MANY_SLOW,
        /** Late answers made the time expected of the others long. */
        LATE_ANSWERS,
        /** Too little time was left for a retry. */
        NO_TIME
    }

    /** What a simulated replica does from one of its requests on. */
    private enum Fault
    {
        FAILS, FAILS_ONCE, NOT_INDEXED, INCOMPLETE, SILENT, LATE, FAILS_LATE;

        boolean isLate()
        {
            return this == LATE || this == FAILS_LATE;
        }
    }

    /**
     * Random rings, levels, spaces and rows, with replicas that fail, report ranges, answer late or never: a read
     * returns every row once, in order, with its newest version, and may fail only when a range has no replica left;
     * its reservation stays within its bound and nothing stays reserved, also after late answers. Runs are added until
     * every rule of the retries and of the discards has applied.
     */
    @Test
    public void randomizedRetries()
    {
        long seed = TEST_RANDOM_SEED.getLong(System.nanoTime());
        logger.info("Seed {}: -D{}={} reproduces the runs", seed, TEST_RANDOM_SEED.getKey(), seed);
        Random seeds = new Random(seed);
        StopPositionRules rules = new StopPositionRules();
        int run = 0;
        Map<Excuse, Integer> failures = new EnumMap<>(Excuse.class);
        Map<Excuse, Integer> timeouts = new EnumMap<>(Excuse.class);
        for (; run < 1500 || (!rules.missing().isEmpty() && run < 30_000); run++)
        {
            Random random = new Random(seeds.nextLong());
            Sim sim = run % 3 == 0 ? severalFailures(random) : anyFaults(random);
            sim.rules = rules;
            // enough for rows of several ranges to be held, and too little to keep them
            long[] spaces = run % 3 == 0 ? new long[]{ 4, 6, 8 } : new long[]{ 1, 1, 2, 4, 6, 10, 64 };
            Space space = new Space(FLOOR * spaces[random.nextInt(spaces.length)]);
            int limit = random.nextInt(3) == 0 ? 1 + random.nextInt(60) : Integer.MAX_VALUE;
            String context = "seed " + seed + ", run " + run + ", " + sim + ", space " + space.size + ", limit " + limit
                             + ", strict " + RetriesIndex.strict + ", most moved " + RetriesIndex.maxMoved;
            try
            {
                sim.start(space, limit);
                sim.consumeAll();
            }
            catch (ReadFailureException e)
            {
                Excuse excuse = sim.failureExcuse();
                assertNotNull(context + ": failed with a replica left", excuse);
                rules.fired(Rule.FAILS_WITHOUT_REPLICAS);
                failures.merge(excuse, 1, Integer::sum);
            }
            catch (ReadTimeoutException e)
            {
                // the exception of a replica that failed with a timeout, too
                boolean waited = sim.nanos > sim.timeoutNanos;
                Excuse excuse = waited ? sim.timeoutExcuse() : sim.failureExcuse();
                assertNotNull(context + ": timed out with a replica left", excuse);
                (waited ? timeouts : failures).merge(excuse, 1, Integer::sum);
            }
            catch (Throwable t)
            {
                throw new AssertionError(context, t);
            }
            finally
            {
                sim.close(context);
            }
        }
        logger.info("Seed {}: {} runs, failures {}, timeouts {}, rules {}", seed, run, failures, timeouts, rules);
        assertEquals("seed " + seed + ": rules that never applied", Collections.emptyList(), rules.missing());
    }

    private Sim anyFaults(Random random)
    {
        int nodes = 2 + random.nextInt(6);
        int rf = Math.min(nodes, 2 + random.nextInt(4));
        int level = random.nextInt(12);
        int places = level < 6 ? 1 : level < 11 ? rf / 2 + 1 : rf;
        Sim sim = new Sim(random, nodes, randomRing(random, nodes, 1 + random.nextInt(6), rf), places);
        int[] sizes = { 100, 4000, 20_000, 60_000 };
        int size = sizes[random.nextInt(sizes.length)];
        boolean large = random.nextInt(3) == 0;
        sim.fill(20 + random.nextInt(150), key -> large && random.nextInt(10) == 0 ? LARGE_ROW : size,
                 1 + random.nextInt(3));
        double[] early = { 0, 0.05, 0.3, 1 };
        sim.earlyStop = early[random.nextInt(early.length)];
        if (random.nextBoolean())
            sim.laggard = random.nextInt(nodes);
        RetriesIndex.strict = random.nextBoolean();
        RetriesIndex.maxMoved = random.nextInt(6) == 0 ? random.nextInt(5) : 2;
        Fault[] faults = Fault.values();
        double faulty = random.nextDouble() * 0.7;
        int silent = 0;
        for (int node = 0; node < nodes; node++)
        {
            if (random.nextDouble() >= faulty)
                continue;
            Fault fault = faults[random.nextInt(faults.length)];
            // each one that never answers can take a third of the timeout
            if (fault == Fault.SILENT && ++silent > 2)
                continue;
            sim.fault(node, fault, 1 + random.nextInt(6));
        }
        return sim;
    }

    /** Several replicas of one place fail one after the other, and another replica lags. */
    private Sim severalFailures(Random random)
    {
        int nodes = 4 + random.nextInt(3);
        int rf = Math.min(nodes, 3 + random.nextInt(3));
        Sim sim = new Sim(random, nodes, randomRing(random, nodes, 1 + random.nextInt(5), rf), 1);
        int[] sizes = { 2000, 4000, 10_000 };
        int size = sizes[random.nextInt(sizes.length)];
        sim.fill(60 + random.nextInt(100), key -> random.nextInt(20) == 0 ? LARGE_ROW : size, 1 + random.nextInt(2));
        sim.earlyStop = 0.1 + random.nextDouble() * 0.7;
        sim.laggard = random.nextInt(nodes);
        RetriesIndex.strict = false;
        RetriesIndex.maxMoved = 2;
        for (int node = 0; node < nodes; node++)
        {
            if (node != sim.laggard && random.nextInt(3) > 0)
                sim.fault(node, Fault.FAILS, 2 + random.nextInt(3));
        }
        return sim;
    }

    private static boolean contains(int[] values, int value)
    {
        for (int one : values)
        {
            if (one == value)
                return true;
        }
        return false;
    }

    /**
     * @return the replicas of each range of a random ring, from the first to the last token
     */
    private static int[][] randomRing(Random random, int nodes, int tokens, int rf)
    {
        List<Integer> owners = new ArrayList<>();
        for (int node = 0; node < nodes; node++)
        {
            for (int t = 0; t < tokens; t++)
                owners.add(node);
        }
        Collections.shuffle(owners, random);
        int[][] ranges = new int[owners.size() + 1][];
        for (int i = 0; i < ranges.length; i++)
        {
            List<Integer> replicas = new ArrayList<>();
            for (int j = 0; replicas.size() < rf; j++)
            {
                int node = owners.get((i + j) % owners.size());
                if (!replicas.contains(node))
                    replicas.add(node);
            }
            Collections.shuffle(replicas, random);
            ranges[i] = replicas.stream().mapToInt(Integer::intValue).toArray();
        }
        return ranges;
    }

    /**
     * Two replicas of a place fail after rows of theirs were kept, and a discard for the frontier moves the third one
     * back before the rows of both: those of the second one are discarded too, although they are its first ones after
     * the frontier, and every row is returned once.
     */
    @Test
    public void rowsOfEveryReplacedReplicaAreDiscardedWithTheirPlace()
    {
        Sim sim = new Sim(new Random(1), 5, new int[][]{ { 0 }, { 1, 2, 3 }, { 1, 2, 3 }, { 4 } }, 1);
        DecoratedKey large = sim.keysFrom(1).get(11);
        sim.fill(100, key -> key.equals(large) ? LARGE_ROW : sim.rangeOf(key) == 3 ? 100 : 4000, 1);
        sim.run(6 * FLOOR, () -> {
            sim.answer(4);
            sim.answer(1, 10);
            sim.fail(1);
            sim.answer(2, 1);
            sim.fail(2);
            sim.answer(3, 1);
            assertEquals(0, sim.coordinator.discardedTokens());
            sim.answer(0, 1);
            assertTrue(sim.rules.applied(Rule.TWO_CLOSED_ATTEMPTS_DISCARD));
        });
    }

    /**
     * A replica completes a range, whose rows are emitted, and never answers for the others: its substitute is asked
     * although the request of the slow replica holds the whole space.
     */
    @Test
    public void replicaSilentAfterACompletedRangeDoesNotBlockItsSubstitute()
    {
        Sim sim = new Sim(new Random(2), 2, new int[][]{ { 0, 1 }, { 0, 1 }, { 0, 1 } }, 1);
        sim.fill(100, key -> 100, 1);
        sim.run(FLOOR, () -> {
            int rows = sim.keysIn(0).size() + 1;
            sim.answer(0, rows);
            sim.consume(rows);
            assertEquals(Collections.singletonList(0), sim.asked());
            sim.checkAfterSeconds(5);
            assertEquals(1, sim.coordinator.slowMoves());
            assertEquals(Arrays.asList(0, 1), sim.asked());
        });
    }

    /**
     * The substitute of a replica that never answers fails, or reports its ranges not indexed: the next check asks the
     * third replica.
     */
    @Test
    public void replicaIsAskedAfterTheSubstituteOfASilentOne()
    {
        for (boolean reports : new boolean[]{ false, true })
        {
            Sim sim = new Sim(new Random(3), 3, new int[][]{ { 0, 1, 2 }, { 0, 1, 2 } }, 1);
            sim.fill(100, key -> 100, 1);
            sim.run(FLOOR, () -> {
                sim.checkAfterSeconds(5);
                assertEquals(Arrays.asList(0, 1), sim.asked());
                if (reports)
                    sim.report(1, Integer.MAX_VALUE, 0, 1);
                else
                    sim.fail(1);
                assertEquals(Collections.singletonList(0), sim.asked());
                sim.checkAfterSeconds(1);
                assertEquals(Arrays.asList(0, 2), sim.asked());
                assertTrue(sim.rules.applied(Rule.SUBSTITUTE_OF_A_SLOW_ATTEMPT_REPLACED));
            });
        }
    }

    /**
     * The ranges that a replica reports in one answer go to each other replica in one request.
     */
    @Test
    public void rangesReportedTogetherAreAskedTogether()
    {
        Sim sim = new Sim(new Random(16), 4,
                          new int[][]{ { 0, 1, 2 }, { 0, 1, 3 }, { 0, 1, 2 }, { 0, 3, 2 }, { 0, 1, 2 } }, 1);
        sim.fill(100, key -> 100, 1);
        sim.run(64 * FLOOR, () -> {
            sim.report(0, Integer.MAX_VALUE, 0, 1, 3);
            assertEquals(Arrays.asList(1, 3), sim.asked());
            assertEquals(3, sim.coordinator.attemptCount());
        });
    }

    /**
     * One replica has nothing indexed and another one never answers, on a ring of many ranges and in the smallest
     * space: the silent one gets one request for its ranges and one for those of the other, and the read completes.
     */
    @Test
    public void silentReplicaGetsOneRequestForTheRangesOfAnother()
    {
        int[][] ring = new int[3 * 256][];
        for (int i = 0; i < ring.length; i++)
            ring[i] = new int[]{ i % 3, (i + 1) % 3, (i + 2) % 3 };
        Sim sim = new Sim(new Random(17), 3, ring, 1);
        sim.fill(300, key -> 100, 1);
        sim.fault(0, Fault.NOT_INDEXED, 1);
        sim.reportsAll = true;
        sim.fault(1, Fault.SILENT, 1);
        sim.run(FLOOR, () -> {});
        assertEquals(2, (int) sim.sentTo.get(1));
        assertTrue(sim.coordinator.attemptCount() + " attempts", sim.coordinator.attemptCount() <= 6);
    }

    /**
     * Two of the three replicas never answer: the third one is asked, and completes the read.
     */
    @Test
    public void twoSilentReplicasAreReplacedByTheThird()
    {
        Sim sim = new Sim(new Random(18), 3, new int[][]{ { 0, 1, 2 }, { 0, 1, 2 } }, 1);
        sim.fill(100, key -> 100, 1);
        sim.fault(0, Fault.SILENT, 1);
        sim.fault(1, Fault.SILENT, 1);
        sim.run(FLOOR, () -> {
            sim.checkAfterSeconds(5);
            assertEquals(Arrays.asList(0, 1), sim.asked());
            // neither the first one again nor the substitute before its time
            sim.check();
            assertEquals(Arrays.asList(0, 1), sim.asked());
            sim.checkAfterSeconds(5);
            assertEquals(Arrays.asList(0, 1, 2), sim.asked());
            assertTrue(sim.rules.applied(Rule.SLOW_SUBSTITUTE_MOVED));
            sim.checkAfterSeconds(1);
            assertEquals(3, sim.coordinator.attemptCount());
        });
    }

    /**
     * A substitute answers and wins over the slow replica, then stops answering: the third replica is asked.
     */
    @Test
    public void substituteThatWonAndStopsAnsweringIsReplaced()
    {
        Sim sim = new Sim(new Random(19), 3, new int[][]{ { 0, 1, 2 }, { 0, 1, 2 } }, 1);
        sim.fill(100, key -> 100, 1);
        sim.fault(0, Fault.SILENT, 1);
        sim.fault(1, Fault.SILENT, 2);
        sim.run(FLOOR, () -> {
            sim.checkAfterSeconds(5);
            sim.answer(1, 10);
            sim.consume(10);
            assertEquals(Arrays.asList(0, 1), sim.asked());
            sim.checkAfterSeconds(5);
            assertEquals(Arrays.asList(0, 1, 2), sim.asked());
        });
    }

    /**
     * A silent replica also becomes the substitute for two ranges that another one reports: its three attempts count
     * as one replica, so all of them are moved and the read completes.
     */
    @Test
    public void attemptsOfOneSilentReplicaCountOnce()
    {
        Sim sim = new Sim(new Random(14), 4, new int[][]{ { 1, 2, 3 }, { 0, 1, 2 }, { 0, 1, 2 }, { 0, 1, 2 } }, 1);
        sim.fill(100, key -> 100, 1);
        sim.fault(1, Fault.SILENT, 1);
        sim.run(64 * FLOOR, () -> {
            sim.report(0, 1, 1);
            sim.report(0, 1, 2);
            sim.answer(0);
            assertEquals(Arrays.asList(1, 1, 1), sim.asked());
            sim.checkAfterSeconds(5);
            assertEquals(3, sim.coordinator.slowMoves());
            assertEquals(Arrays.asList(1, 1, 1, 2, 2, 2), sim.asked());
        });
    }

    /**
     * A slow replica fails after its range went to a silent one: the next check asks the third replica.
     */
    @Test
    public void replicaIsAskedWhenTheSubstituteOfAFailedSlowOneIsSilent()
    {
        Sim sim = new Sim(new Random(15), 3, new int[][]{ { 0, 1, 2 }, { 0, 1, 2 } }, 1);
        sim.fill(100, key -> 100, 1);
        sim.fault(1, Fault.SILENT, 1);
        sim.run(FLOOR, () -> {
            sim.checkAfterSeconds(5);
            assertEquals(Arrays.asList(0, 1), sim.asked());
            sim.fail(0);
            assertEquals(Collections.singletonList(1), sim.asked());
            sim.checkAfterSeconds(5);
            assertEquals(Arrays.asList(1, 2), sim.asked());
        });
    }

    /**
     * A slow replica that holds the whole space gets several substitutes: one at a time is asked beyond the space.
     */
    @Test
    public void substitutesOfASlowReplicaAreAskedBeyondTheSpaceOneByOne()
    {
        Sim sim = new Sim(new Random(4), 4, new int[][]{ { 0, 1 }, { 0, 2 }, { 0, 3 }, { 0, 3 } }, 1);
        sim.fill(100, key -> 100, 1);
        sim.run(FLOOR, () -> {
            sim.checkAfterSeconds(5);
            assertEquals(4, sim.coordinator.attemptCount());
            assertEquals(Arrays.asList(0, 1), sim.asked());
            assertEquals(2 * FLOOR, sim.space.max);
        });
    }

    /**
     * While a silent replica holds the whole space, its substitute is asked for as many rows as a first request, not
     * for one row at a time.
     */
    @Test
    public void requestBeyondTheSpaceAsksForTheFirstByteLimit()
    {
        Sim sim = new Sim(new Random(5), 2, new int[][]{ { 0, 1 }, { 0, 1 } }, 1);
        sim.fill(3000, key -> 100, 1);
        sim.fault(0, Fault.SILENT, 1);
        sim.run(FLOOR, () -> {});
        assertTrue(sim.requests + " requests", sim.requests < 30);
    }

    /**
     * A replica completes its ranges because one of them went to a substitute, and rows that it gave there are then
     * discarded: it has nothing left to read, and is not asked again.
     */
    @Test
    public void replicaWithoutRangesLeftIsNotAsked()
    {
        Sim sim = new Sim(new Random(6), 4, new int[][]{ { 0 }, { 1, 2 }, { 1, 2 }, { 3 } }, 1);
        int answered = sim.keysIn(1).size() + 5;
        DecoratedKey large = sim.keysFrom(1).get(answered);
        sim.fill(100, key -> key.equals(large) ? LARGE_ROW : sim.rangeOf(key) == 3 ? 100 : 1000, 1);
        sim.run(6 * FLOOR, () -> {
            sim.answer(3);
            assertEquals(answered, sim.answer(1, answered));
            sim.report(1, 1, 2);
            assertEquals(Arrays.asList(0, 2), sim.asked());
            assertEquals(1, sim.answer(2, 1));
            assertEquals(0, sim.coordinator.discardedTokens());
            sim.answer(0, 1);
            assertTrue(sim.coordinator.discardedTokens() > 0);
            assertFalse(sim.asked().contains(1));
        });
    }

    /**
     * The completion reads of a partition take the place of the rows held after the frontier; when there are none left
     * to discard, only the first partition of a window gets its bytes.
     */
    @Test
    public void completionReadsDiscardTheRowsAfterTheFrontier()
    {
        Sim sim = new Sim(new Random(8), 2, new int[][]{ { 0 }, { 1 } }, 1);
        sim.fill(100, key -> 4000, 1);
        sim.start(new Space(4 * FLOOR), Integer.MAX_VALUE);
        try
        {
            int held = sim.answer(1, 20);
            assertTrue(held + " held", held > 1);
            assertEquals(0, sim.coordinator.discardedTokens());
            // nothing is discarded for bytes that the space cannot hold
            assertFalse(sim.coordinator.takeForCompletion(sim.space.size + 1, false));
            assertEquals(0, sim.coordinator.discardedTokens());
            int taken = 0;
            while (sim.coordinator.takeForCompletion(4000, false))
                taken++;
            // the first token held after the frontier is kept
            assertEquals(held - 1, sim.coordinator.discardedTokens());
            assertTrue(taken + " taken", taken >= held - 1);
            assertTrue(sim.space.max <= sim.space.size);
            assertTrue(sim.coordinator.takeForCompletion(4000, true));
        }
        finally
        {
            sim.close("completion reads");
        }
    }

    /**
     * Rows that a slow replica gave are discarded while its substitute is open: both move back, and its late answer is
     * not used.
     */
    @Test
    public void slowReplicaAndItsSubstituteMoveBackTogether()
    {
        Sim sim = new Sim(new Random(7), 4, new int[][]{ { 0 }, { 1, 2 }, { 1, 2 }, { 3 } }, 1);
        sim.fill(100, key -> sim.rangeOf(key) == 3 ? 100 : 4000, 1);
        sim.run(4 * FLOOR, () -> {
            sim.answer(3);
            sim.answer(1, 10);
            assertEquals(Arrays.asList(0, 1), sim.asked());
            sim.checkAfterSeconds(5);
            assertEquals(1, sim.coordinator.slowMoves());
            assertEquals(0, sim.coordinator.discardedTokens());
            // the space is full: the rows it keeps need the place of the ones ahead
            assertEquals(2, sim.answer(0, 2));
            assertTrue(sim.rules.applied(Rule.COMPETING_ATTEMPTS_MOVE_BACK));
            sim.answer(1);
            assertEquals(1, sim.coordinator.ignoredAnswers());
        });
    }

    /**
     * A replica that moved back fails before the frontier reaches it: its substitute waits for the frontier too.
     */
    @Test
    public void substituteOfAReplicaThatMovedBackWaitsForTheFrontier()
    {
        Sim sim = new Sim(new Random(13), 4, new int[][]{ { 0 }, { 1, 2 }, { 1, 2 }, { 3 } }, 1);
        sim.fill(100, key -> sim.rangeOf(key) == 3 ? 100 : 4000, 1);
        sim.run(4 * FLOOR, () -> {
            sim.answer(3);
            sim.answer(1, 10);
            sim.answer(0, 2);
            assertTrue(sim.coordinator.discardedTokens() > 0);
            sim.fail(1);
            assertEquals(4, sim.coordinator.attemptCount());
            assertEquals(Collections.singletonList(0), sim.asked());
        });
    }

    /**
     * Two replicas of a place fail after an answer each: the third one reads only what is after the rows of both.
     */
    @Test
    public void rowsOfFailedReplicasAreNotReadAgain()
    {
        Sim sim = new Sim(new Random(8), 3, new int[][]{ { 0, 1, 2 }, { 0, 1, 2 } }, 1);
        sim.fill(100, key -> 100, 1);
        sim.run(64 * FLOOR, () -> {
            for (int node = 0; node < 2; node++)
            {
                sim.answer(node, 10);
                sim.fail(node);
            }
            assertTrue(sim.rules.applied(Rule.ROWS_OF_TWO_EARLIER_ATTEMPTS_KEPT));
            assertEquals(80, sim.answer(2));
        });
    }

    /**
     * An attempt is not moved for being slow when too little time is left for another one.
     */
    @Test
    public void slowReplicaIsNotMovedCloseToTheDeadline()
    {
        Sim sim = new Sim(new Random(9), 2, new int[][]{ { 0, 1 }, { 0, 1 } }, 1);
        sim.fill(20, key -> 100, 1);
        sim.run(FLOOR, () -> {
            sim.nanos = sim.timeoutNanos - StopPositionCoordinator.MIN_RETRY_NANOS + 1;
            sim.check();
            assertEquals(Collections.singletonList(0), sim.asked());
            sim.answer(0);
        });
    }

    /**
     * Ranges reported when too little time is left for another attempt fail the read.
     */
    @Test
    public void rangesReportedCloseToTheDeadlineFailTheRead()
    {
        Sim sim = new Sim(new Random(20), 2, new int[][]{ { 0, 1 }, { 0, 1 } }, 1);
        sim.fill(20, key -> 100, 1);
        sim.start(new Space(FLOOR), Integer.MAX_VALUE);
        try
        {
            sim.nanos = sim.timeoutNanos - StopPositionCoordinator.MIN_RETRY_NANOS + 1;
            sim.report(0, Integer.MAX_VALUE, 0, 1);
            assertEquals(Collections.emptyList(), sim.asked());
            assertThatThrownBy(sim::consumeAll).isInstanceOf(ReadFailureException.class);
        }
        finally
        {
            sim.close("reported late");
        }
    }

    /**
     * The failure of a read names the replicas that were replaced before, with their reasons.
     */
    @Test
    public void failureNamesTheReplicasReplacedBefore()
    {
        for (boolean reports : new boolean[]{ false, true })
        {
            Sim sim = new Sim(new Random(10), 2, new int[][]{ { 0, 1 }, { 0, 1 } }, 1);
            sim.fill(20, key -> 100, 1);
            sim.start(new Space(FLOOR), Integer.MAX_VALUE);
            try
            {
                if (reports)
                    sim.report(0, Integer.MAX_VALUE, 0, 1);
                else
                    sim.fail(0, RequestFailureReason.INDEX_NOT_AVAILABLE);
                sim.fail(1, RequestFailureReason.INDEX_OVERLOADED);
                assertThatThrownBy(sim::consumeAll)
                .isInstanceOfSatisfying(ReadFailureException.class, e -> {
                    assertEquals(RequestFailureReason.INDEX_NOT_AVAILABLE,
                                 e.failureReasonByEndpoint.get(sim.nodes.get(0)));
                    assertEquals(RequestFailureReason.INDEX_OVERLOADED,
                                 e.failureReasonByEndpoint.get(sim.nodes.get(1)));
                });
            }
            finally
            {
                sim.close("replaced");
            }
        }
    }

    /**
     * The failure that ended a read is the one it is thrown with, though the replica fails again before the reader sees
     * the first.
     */
    @Test
    public void laterFailureOfAReplicaDoesNotReplaceTheFirst()
    {
        Sim sim = new Sim(new Random(10), 2, new int[][]{ { 0, 1 }, { 0, 1 } }, 1);
        sim.fill(20, key -> 100, 1);
        sim.start(new Space(FLOOR), Integer.MAX_VALUE);
        try
        {
            Request request = sim.take(0);
            sim.fail(0, RequestFailureReason.INDEX_RESULT_TOO_LARGE);
            sim.coordinator.onFailure(request, request.endpoint(), RequestFailureReason.UNKNOWN);
            assertThatThrownBy(sim::consumeAll)
            .isInstanceOfSatisfying(ReadFailureException.class,
                                    e -> assertEquals(RequestFailureReason.INDEX_RESULT_TOO_LARGE,
                                                      e.failureReasonByEndpoint.get(sim.nodes.get(0))));
        }
        finally
        {
            sim.close("two failures");
        }
    }

    /**
     * A request that cannot be sent for a check, whose thread nobody waits for, fails the read at once.
     */
    @Test
    public void failureToSendASubstituteFailsTheRead()
    {
        Sim sim = new Sim(new Random(11), 2, new int[][]{ { 0, 1 }, { 0, 1 } }, 1);
        sim.fill(20, key -> 100, 1);
        sim.start(new Space(FLOOR), Integer.MAX_VALUE);
        try
        {
            sim.throwOnSend = true;
            sim.checkAfterSeconds(5);
            assertThatThrownBy(sim::consumeAll).isInstanceOf(ReadFailureException.class);
            assertEquals(1, sim.asked().size());
        }
        finally
        {
            sim.close("failure to send");
        }
    }

    /**
     * The check runs with the state of the thread that started the read, so that it traces for the statement.
     */
    @Test
    public void checkRunsWithTheStateOfTheStatement()
    {
        Sim sim = new Sim(new Random(12), 2, new int[][]{ { 0, 1 }, { 0, 1 } }, 1);
        sim.fill(20, key -> 100, 1);
        ClientWarn.instance.captureWarnings();
        ClientWarn.State statement = ClientWarn.instance.get();
        try
        {
            sim.start(new Space(64 * FLOOR), Integer.MAX_VALUE);
            ClientWarn.instance.resetWarnings();
            sim.checkAfterSeconds(5);
            assertEquals(Arrays.asList(0, 1), sim.asked());
            assertSame(statement, sim.stateOfLastSend);
        }
        finally
        {
            ClientWarn.instance.resetWarnings();
            sim.close("state");
        }
    }

    /**
     * The checks do not run on the thread that advances the approximate clock of the node.
     */
    @Test
    public void checksRunOnTheExecutorOfShortTasks() throws InterruptedException
    {
        AtomicReference<String> thread = new AtomicReference<>();
        CountDownLatch ran = new CountDownLatch(1);
        ScheduledFuture<?> checks = StopPositionCoordinator.MessagingTransport.instance.scheduleSlowChecks(() -> {
            thread.set(Thread.currentThread().getName());
            ran.countDown();
        }, 1, TimeUnit.HOURS.toNanos(1));
        try
        {
            assertTrue(ran.await(1, TimeUnit.MINUTES));
        }
        finally
        {
            checks.cancel(false);
        }
        assertThat(thread.get()).startsWith("ScheduledTasks");
    }

    /**
     * Simulated replicas and their transport. The ranges cut the ring in equal parts.
     */
    private final class Sim implements StopPositionCoordinator.Transport
    {
        private final Random random;
        private final int places;
        private final int[][] ranges;
        final List<InetAddressAndPort> nodes = new ArrayList<>();
        private final List<ReplicaPlan.ForRangeRead> plans = new ArrayList<>();
        private final Map<Integer, TreeMap<DecoratedKey, ImmutableBTreePartition>> data = new HashMap<>();
        private final TreeMap<DecoratedKey, Long> newest = new TreeMap<>();
        private final Map<Integer, Fault> faults = new HashMap<>();
        private final Map<Integer, Integer> faultsFrom = new HashMap<>();
        private final Map<Integer, RequestFailureReason> reasons = new HashMap<>();
        private final Map<Integer, Integer> sentTo = new HashMap<>();
        // the requests without an answer, in the order they were sent, with their number for the replica
        private final List<Request> pending = new ArrayList<>();
        private final Map<Request, Integer> numbers = new IdentityHashMap<>();
        // for each range, the attempt of each replica that was asked for it
        private final List<Map<Integer, StopPositionCoordinator.Attempt>> askedFor = new ArrayList<>();
        // for each range, the replicas that reported it or failed
        private final List<Set<Integer>> unusable = new ArrayList<>();
        double earlyStop;
        int laggard = -1;
        boolean throwOnSend;
        // reports every range it is asked for, instead of some of them
        boolean reportsAll;
        StopPositionRules rules = new StopPositionRules();

        final long timeoutNanos;
        private final Dispatcher.RequestTime requestTime = Dispatcher.RequestTime.forImmediateExecution();
        long nanos;
        StopPositionCoordinator coordinator;
        Space space;
        int requests;
        ClientWarn.State stateOfLastSend;
        private Runnable check;
        private boolean cancelled;
        private boolean closed;
        // answers as the replicas do when the read waits, instead of as the test says
        private boolean automatic;
        private long largestRow;
        // the most requests at once that a request at the frontier does not wait for
        private int mostNotWaitedFor;
        private int limit;
        private final List<DecoratedKey> returned = new ArrayList<>();

        Sim(Random random, int nodes, int[][] ranges, int places)
        {
            this.random = random;
            this.ranges = ranges;
            this.places = places;
            this.timeoutNanos = requestTime.computeTimeout(requestTime.startedAtNanos(),
                                                           DatabaseDescriptor.getRangeRpcTimeout(NANOSECONDS));
            for (int i = 0; i < nodes; i++)
            {
                try
                {
                    this.nodes.add(InetAddressAndPort.getByAddress(new byte[]{ 127, 3, 0, (byte) (i + 1) }));
                }
                catch (UnknownHostException e)
                {
                    throw new AssertionError(e);
                }
            }
            int rf = 0;
            for (int[] range : ranges)
                rf = Math.max(rf, range.length);
            ConsistencyLevel level = places == 1 ? ConsistencyLevel.ONE
                                                 : places == rf ? ConsistencyLevel.ALL : ConsistencyLevel.QUORUM;
            Keyspace keyspace = Keyspace.open(KEYSPACE);
            for (int i = 0; i < ranges.length; i++)
            {
                askedFor.add(new HashMap<>());
                unusable.add(new HashSet<>());
                Range<Token> range = new Range<>(end(i - 1), end(i));
                Replica[] all = new Replica[ranges[i].length];
                for (int r = 0; r < all.length; r++)
                    all[r] = Replica.fullReplica(this.nodes.get(ranges[i][r]), range);
                plans.add(new ReplicaPlan.ForRangeRead(keyspace, keyspace.getReplicationStrategy(), level,
                                                       Range.makeRowRange(range), EndpointsForRange.of(all),
                                                       EndpointsForRange.of(Arrays.copyOf(all, places)), 1));
            }
        }

        /** The token that ends a range; the minimum before the first and after the last one. */
        private Token end(int range)
        {
            if (range < 0 || range == ranges.length - 1)
                return Murmur3Partitioner.instance.getMinimumToken();
            return new LongToken(Long.MIN_VALUE + (range + 1) * (Long.MAX_VALUE / ranges.length * 2));
        }

        int rangeOf(DecoratedKey key)
        {
            for (int i = 0; i < plans.size(); i++)
            {
                if (plans.get(i).range().contains(key))
                    return i;
            }
            throw new AssertionError(key);
        }

        private DecoratedKey key(int k)
        {
            return cfs.metadata().partitioner.decorateKey(ByteBufferUtil.bytes(k));
        }

        /** The first 100 keys that are in a range, in token order. */
        List<DecoratedKey> keysIn(int range)
        {
            List<DecoratedKey> keys = keysFrom(range);
            keys.removeIf(key -> rangeOf(key) != range);
            return keys;
        }

        /** The first 100 keys that are in a range or after it, in token order. */
        List<DecoratedKey> keysFrom(int range)
        {
            List<DecoratedKey> keys = new ArrayList<>();
            for (int k = 0; k < 100; k++)
            {
                if (rangeOf(key(k)) >= range)
                    keys.add(key(k));
            }
            Collections.sort(keys);
            return keys;
        }

        /**
         * Writes versions of rows. Each one is on enough replicas that every choice of the places sees it.
         */
        void fill(int count, ToIntFunction<DecoratedKey> sizes, int versions)
        {
            long timestamp = 1000;
            for (int k = 0; k < count; k++)
            {
                DecoratedKey key = key(k);
                int[] replicas = ranges[rangeOf(key)];
                int fewest = replicas.length - places + 1;
                for (int v = 1 + random.nextInt(versions); v > 0; v--)
                {
                    timestamp++;
                    Row row = new RowUpdateBuilder(cfs.metadata(), timestamp, key.getKey())
                              .add("v", 0)
                              .add("p", ByteBuffer.allocate(sizes.applyAsInt(key)))
                              .build()
                              .getPartitionUpdate(cfs.metadata())
                              .lastRow();
                    PartitionUpdate update = PartitionUpdate.singleRowUpdate(cfs.metadata(), key, row);
                    ImmutableBTreePartition partition = ImmutableBTreePartition.create(update.unfilteredIterator());
                    largestRow = Math.max(largestRow, partition.lastRow().dataSize());
                    List<Integer> on = new ArrayList<>();
                    for (int replica : replicas)
                        on.add(replica);
                    Collections.shuffle(on, random);
                    for (int replica : on.subList(0, fewest + random.nextInt(places)))
                        data.computeIfAbsent(replica, r -> new TreeMap<>()).put(key, partition);
                }
                newest.put(key, timestamp);
            }
        }

        void fault(int node, Fault fault, int from)
        {
            RequestFailureReason[] retriable = { RequestFailureReason.INDEX_NOT_AVAILABLE,
                                                 RequestFailureReason.INDEX_BUILD_IN_PROGRESS,
                                                 RequestFailureReason.INDEX_OVERLOADED, RequestFailureReason.TIMEOUT,
                                                 RequestFailureReason.NODE_DOWN, RequestFailureReason.UNKNOWN_TABLE,
                                                 RequestFailureReason.UNKNOWN_COLUMN,
                                                 RequestFailureReason.INCOMPATIBLE_SCHEMA };
            faults.put(node, fault);
            faultsFrom.put(node, from);
            reasons.put(node, retriable[random.nextInt(retriable.length)]);
        }

        /** Reads the whole ring: first as the test says, then as the replicas answer. */
        void run(long spaceSize, Runnable first)
        {
            start(new Space(spaceSize), Integer.MAX_VALUE);
            try
            {
                first.run();
                consumeAll();
            }
            finally
            {
                close(toString());
            }
        }

        void start(Space space, int limit)
        {
            this.space = space;
            this.limit = limit;
            RetriesIndex.space = space;
            PartitionRangeReadCommand command =
                (PartitionRangeReadCommand) Util.cmd(cfs).filterOn("v", Operator.EQ, 0).build();
            coordinator = new StopPositionCoordinator(command, plans, limit, 0, this, requestTime,
                                                      QueryInfoTracker.ReadTracker.NOOP, completed -> {},
                                                      () -> requestTime.startedAtNanos() + nanos)
            {
                @Override
                void awaitEvent(long left)
                {
                    assertTrue("the read waits", automatic);
                    step();
                }
            };
            rules.start(coordinator, space.size);
            coordinator.start(true);
            afterEvent();
        }

        void consume(int count)
        {
            for (int i = 0; i < count && coordinator.hasNext(); i++)
            {
                try (RowIterator partition = coordinator.next())
                {
                    DecoratedKey key = partition.partitionKey();
                    returned.add(key);
                    assertEquals("version of " + key, (long) newest.get(key),
                                 partition.next().primaryKeyLivenessInfo().timestamp());
                }
                afterEvent();
            }
        }

        void consumeAll()
        {
            automatic = true;
            consume(limit - returned.size());
            List<DecoratedKey> expected = new ArrayList<>(newest.keySet());
            assertEquals(expected.subList(0, Math.min(limit, expected.size())), returned);
        }

        void close(String context)
        {
            coordinator.close();
            closed = true;
            assertTrue(context, check == null || cancelled);
            assertEquals(context, 0, space.total);
            // neither a check nor the answers that arrive now change anything
            if (check != null)
                check.run();
            for (Request request : new ArrayList<>(pending))
                answer(request, Integer.MAX_VALUE, Collections.emptyList(), Collections.emptyList());
            assertEquals(context, 0, space.total);
            long bound = space.size + coordinator.attemptCount() * largestRow
                         + mostNotWaitedFor * coordinator.firstByteLimit();
            assertTrue(context + ": reserved " + space.max + " beyond " + bound, space.max <= bound);
        }

        /**
         * @return why the read may fail, or null if it may not: a range has too few replicas that did not fail nor
         * report it, or every replica of it was asked, one may have lost its place to another, or no time is left
         */
        @Nullable
        Excuse failureExcuse()
        {
            if (timeoutNanos - nanos < StopPositionCoordinator.MIN_RETRY_NANOS)
                return Excuse.NO_TIME;
            Excuse excuse = null;
            for (int range = 0; range < ranges.length; range++)
            {
                if (ranges[range].length - unusable.get(range).size() < places)
                    return Excuse.TOO_FEW_REPLICAS;
                // a substitute that waits for space was not asked yet
                if (askedFor.get(range).size() == ranges[range].length || coordinator.slowMoves() > 0)
                    excuse = Excuse.SPARE_USED;
            }
            return excuse;
        }

        /**
         * @return why the read may wait until its deadline, or null if it may not, for the ranges from the last
         * row returned on: an attempt holds the rows of the others back from where it was asked, also when its ranges
         * are further
         */
        @Nullable
        Excuse timeoutExcuse()
        {
            int silent = 0;
            boolean late = false;
            for (Fault fault : faults.values())
            {
                if (fault == Fault.SILENT)
                    silent++;
                late |= fault.isLate();
            }
            if (silent > RetriesIndex.maxMoved)
                return Excuse.TOO_MANY_SLOW;
            int first = returned.isEmpty() ? 0 : rangeOf(returned.get(returned.size() - 1));
            Excuse excuse = null;
            for (int range = first; range < ranges.length; range++)
            {
                Set<Integer> lost = new HashSet<>(unusable.get(range));
                boolean silentHere = false;
                for (int node : ranges[range])
                {
                    if (faults.get(node) == Fault.SILENT)
                    {
                        lost.add(node);
                        silentHere = true;
                    }
                }
                if (ranges[range].length - lost.size() < places)
                    return Excuse.TOO_FEW_REPLICAS;
                if (askedFor.get(range).size() == ranges[range].length)
                    excuse = Excuse.SPARE_USED;
                // the time of a late answer can be so long that a silent replica does not look slow after it
                else if (silentHere && late)
                    excuse = Excuse.LATE_ANSWERS;
            }
            return excuse;
        }

        private int indexOf(AbstractBounds<PartitionPosition> bounds)
        {
            for (int i = 0; i < plans.size(); i++)
            {
                if (plans.get(i).range().right.equals(bounds.right))
                    return i;
            }
            throw new AssertionError(bounds);
        }

        private void unusable(int node)
        {
            for (int range = 0; range < ranges.length; range++)
            {
                for (int replica : ranges[range])
                {
                    if (replica == node)
                        unusable.get(range).add(node);
                }
            }
        }

        @Override
        public void sendCompletion(StopPositionCoordinator sender, CompletionRead read,
                                   StopPositionCoordinator.Attempt attempt)
        {
            throw new AssertionError("a completion read");
        }

        @Override
        public void send(StopPositionCoordinator sender, Request request)
        {
            if (throwOnSend)
                throw new IllegalStateException("simulated failure to send");
            assertFalse("sent after the end", closed);
            assertTrue("endless requests", ++requests <= MOST_REQUESTS);
            assertFalse("a request without ranges", request.commands.isEmpty());
            int node = nodes.indexOf(request.endpoint());
            for (AbstractBounds<PartitionPosition> bounds : request.bounds())
            {
                int range = indexOf(bounds);
                StopPositionCoordinator.Attempt other = askedFor.get(range).putIfAbsent(node, request.attempt);
                // this ends the moves of a range: it has at most as many attempts as replicas
                assertTrue("two attempts of a replica for a range", other == null || other == request.attempt);
                assertTrue("not a replica of the range", contains(ranges[range], node));
            }
            numbers.put(request, sentTo.merge(node, 1, Integer::sum));
            pending.add(request);
            stateOfLastSend = ClientWarn.instance.get();
        }

        @Override
        public ScheduledFuture<?> scheduleSlowChecks(Runnable check, long delayNanos, long periodNanos)
        {
            this.check = check;
            return new ScheduledFuture<Object>()
            {
                @Override
                public boolean cancel(boolean interrupt)
                {
                    cancelled = true;
                    return true;
                }

                @Override
                public boolean isCancelled()
                {
                    return cancelled;
                }

                @Override
                public boolean isDone()
                {
                    return cancelled;
                }

                @Override
                public Object get()
                {
                    return null;
                }

                @Override
                public Object get(long timeout, TimeUnit unit)
                {
                    return null;
                }

                @Override
                public long getDelay(TimeUnit unit)
                {
                    return 0;
                }

                @Override
                public int compareTo(Delayed other)
                {
                    return 0;
                }
            };
        }

        /** The nodes that have a request to answer, in the order they were asked. */
        List<Integer> asked()
        {
            List<Integer> asked = new ArrayList<>();
            for (Request request : pending)
                asked.add(nodes.indexOf(request.endpoint()));
            return asked;
        }

        void checkAfterSeconds(int seconds)
        {
            nanos += TimeUnit.SECONDS.toNanos(seconds);
            check();
        }

        void check()
        {
            check.run();
            afterEvent();
        }

        void fail(int node)
        {
            fail(node, RequestFailureReason.INDEX_OVERLOADED);
        }

        void fail(int node, RequestFailureReason reason)
        {
            Request request = take(node);
            pending.remove(request);
            unusable(node);
            coordinator.onFailure(request, request.endpoint(), reason);
            afterEvent();
        }

        /** @return the rows of the answer */
        int answer(int node)
        {
            return answer(node, Integer.MAX_VALUE);
        }

        /** Answers with at most some rows. */
        int answer(int node, int most)
        {
            return answer(take(node), most, Collections.emptyList(), Collections.emptyList());
        }

        /** Answers with at most some rows, and reports ranges not indexed. */
        void report(int node, int most, int... notIndexed)
        {
            List<Range<Token>> reported = new ArrayList<>();
            for (int range : notIndexed)
                reported.add(new Range<>(end(range - 1), end(range)));
            answer(take(node), most, reported, Collections.emptyList());
        }

        private Request take(int node)
        {
            for (Request request : pending)
            {
                if (request.endpoint().equals(nodes.get(node)))
                    return request;
            }
            throw new AssertionError("node " + node + " has no request: " + asked());
        }

        private int answer(Request request, int most, List<Range<Token>> notIndexed, List<Range<Token>> incomplete)
        {
            pending.remove(request);
            int node = nodes.indexOf(request.endpoint());
            List<List<ImmutableBTreePartition>> rowsByRange = new ArrayList<>();
            Token stop = null;
            Token previous = null;
            int rows = 0;
            long bytes = 0;
            for (AbstractBounds<PartitionPosition> bounds : request.bounds())
            {
                List<ImmutableBTreePartition> answered = new ArrayList<>();
                rowsByRange.add(answered);
                if (stop != null)
                    continue;
                TreeMap<DecoratedKey, ImmutableBTreePartition> local = data.getOrDefault(node, new TreeMap<>());
                for (Map.Entry<DecoratedKey, ImmutableBTreePartition> entry : local.entrySet())
                {
                    if (!bounds.contains(entry.getKey()))
                        continue;
                    if (previous != null
                        && (rows >= Math.min(most, request.limits.rowLimit) || bytes >= request.limits.byteLimit
                            || (automatic && (node == laggard || random.nextDouble() < earlyStop))))
                    {
                        stop = previous;
                        break;
                    }
                    answered.add(entry.getValue());
                    rows++;
                    bytes += entry.getValue().lastRow().dataSize();
                    previous = entry.getKey().getToken();
                }
            }
            Map<ParamType, Object> params = new EnumMap<>(ParamType.class);
            params.put(ParamType.INDEX_READ_RESULT, new IndexReadResult(stop, notIndexed, incomplete, 0));
            List<Range<Token>> refused = new ArrayList<>(notIndexed);
            if (RetriesIndex.strict)
                refused.addAll(incomplete);
            for (AbstractBounds<PartitionPosition> bounds : request.bounds())
            {
                for (Range<Token> range : refused)
                {
                    if (range.right.equals(bounds.right.getToken()))
                        unusable.get(indexOf(bounds)).add(node);
                }
            }
            coordinator.onAnswer(request, request.endpoint(), params, rowsByRange);
            if (!closed)
            {
                if (!notIndexed.isEmpty() || (!incomplete.isEmpty() && RetriesIndex.strict))
                    rules.afterReport(coordinator, request.endpoint(), notIndexed.isEmpty());
                afterEvent();
            }
            return rows;
        }

        private void afterEvent()
        {
            rules.observe(coordinator);
            assertEquals("bytes in use", coordinator.accountedBytes(), coordinator.usedBytes());
            int notWaitedFor = 0;
            for (Request request : pending)
            {
                if (request.ignored || request.attempt.isSubstitutedWhereUnfinished())
                    notWaitedFor++;
            }
            mostNotWaitedFor = Math.max(mostNotWaitedFor, notWaitedFor);
        }

        private boolean isFaulty(Request request)
        {
            int node = nodes.indexOf(request.endpoint());
            return faults.containsKey(node) && numbers.get(request) >= faultsFrom.get(node);
        }

        @Nullable
        private Fault faultOf(Request request)
        {
            return isFaulty(request) ? faults.get(nodes.indexOf(request.endpoint())) : null;
        }

        /**
         * One event: an answer in any order, or a check, at times after a while. When only late and silent replicas are
         * left, time passes until a check asks other ones, or the late ones answer, or the deadline has passed.
         */
        private void step()
        {
            List<Request> prompt = new ArrayList<>();
            List<Request> late = new ArrayList<>();
            for (Request request : pending)
            {
                Fault fault = faultOf(request);
                if (fault != null && fault.isLate())
                    late.add(request);
                else if (fault != Fault.SILENT)
                    prompt.add(request);
            }
            // the others look slow too when time passes before they answer
            if (!late.isEmpty() && nanos < timeoutNanos / 3 && random.nextInt(8) == 0)
                movedAfter(2 * StopPositionCoordinator.MIN_SLOW_NANOS);
            else if (check != null && random.nextInt(4) == 0)
                check();
            else if (!prompt.isEmpty() && (late.isEmpty() || random.nextInt(20) > 0))
                answerAsReplica(prompt.get(random.nextInt(prompt.size())));
            else if (!prompt.isEmpty() || !movedAfter(2 * StopPositionCoordinator.MIN_SLOW_NANOS)
                                          && !movedAfter(timeoutNanos / 3))
            {
                if (late.isEmpty())
                    nanos = Math.max(nanos, timeoutNanos + 1);
                else
                    answerLate(late.get(random.nextInt(late.size())));
            }
        }

        /** @return whether a check after a time asked another replica */
        private boolean movedAfter(long time)
        {
            if (check == null || nanos + time >= timeoutNanos)
                return false;
            nanos += time;
            int before = requests;
            check();
            return requests > before;
        }

        private void answerLate(Request request)
        {
            boolean fails = faultOf(request) == Fault.FAILS_LATE;
            rules.beforeLateAnswer(coordinator, request.endpoint(), fails);
            answerAsReplica(request);
        }

        private void answerAsReplica(Request request)
        {
            int node = nodes.indexOf(request.endpoint());
            Fault fault = faultOf(request);
            if (fault == Fault.FAILS || fault == Fault.FAILS_LATE
                || (fault == Fault.FAILS_ONCE && numbers.get(request).equals(faultsFrom.get(node))))
            {
                pending.remove(request);
                unusable(node);
                coordinator.onFailure(request, request.endpoint(), reasons.get(node));
                afterEvent();
                return;
            }
            List<Range<Token>> reported = new ArrayList<>();
            if (fault == Fault.NOT_INDEXED || fault == Fault.INCOMPLETE)
            {
                List<AbstractBounds<PartitionPosition>> asked = new ArrayList<>(request.bounds());
                Collections.shuffle(asked, random);
                int count = reportsAll ? asked.size() : 1 + random.nextInt(asked.size());
                for (AbstractBounds<PartitionPosition> one : asked.subList(0, count))
                {
                    Token left = one.left.getToken();
                    // the range is asked from just before this token, not from just after it
                    if (!left.isMinimum() && one.left.compareTo(left.maxKeyBound()) < 0)
                        left = new LongToken(((LongToken) left).token - 1);
                    reported.add(new Range<>(left, one.right.getToken()));
                }
            }
            answer(request, Integer.MAX_VALUE, fault == Fault.NOT_INDEXED ? reported : Collections.emptyList(),
                   fault == Fault.INCOMPLETE ? reported : Collections.emptyList());
        }

        @Override
        public String toString()
        {
            return nodes.size() + " nodes, ranges " + Arrays.deepToString(ranges) + ", " + places + " places, "
                   + newest.size() + " keys, largest row " + largestRow + ", early stop " + earlyStop + ", laggard "
                   + laggard + ", faults " + faults + " from " + faultsFrom + " with " + reasons;
        }
    }

    /** A space of a given size that counts what is reserved. */
    private static final class Space implements Index.RowSpace
    {
        final long size;
        long total;
        long max;

        Space(long size)
        {
            this.size = size;
        }

        @Override
        public synchronized long reserveUpTo(long min, long wanted)
        {
            long free = size - total;
            if (free < min)
                return 0;
            long got = Math.min(wanted, free);
            reserveAnyway(got);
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

    /** An index whose plan retries per range. */
    public static final class RetriesIndex extends StubIndex
    {
        static volatile Index.RowSpace space;
        static volatile boolean strict;
        static volatile int maxMoved;

        public RetriesIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public void register(IndexRegistry registry)
        {
            registry.registerIndex(this, new Index.Group.Key(this), RetriesGroup::new);
        }
    }

    private static final class RetriesGroup extends StubIndexGroup
    {
        @Override
        public Index.QueryPlan queryPlanFor(RowFilter rowFilter)
        {
            Index index = getIndexes().iterator().next();
            for (RowFilter.Expression expression : rowFilter.expressions())
            {
                if (index.supportsExpression(expression))
                    return new RetriesPlan(index, index.getPostIndexQueryFilter(rowFilter));
            }
            return null;
        }

        private final class RetriesPlan extends StubQueryPlan
        {
            RetriesPlan(Index index, RowFilter postIndexFilter)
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
                return RetriesIndex.space;
            }

            @Override
            public boolean retriesPerRange()
            {
                return true;
            }

            @Override
            public int maxMovedAttempts()
            {
                return RetriesIndex.maxMoved;
            }

            @Override
            public RequestFailureReason onReadResult(InetAddressAndPort from, IndexReadResult result)
            {
                return RetriesIndex.strict && !result.incomplete.isEmpty() ? RequestFailureReason.INDEX_RANGE_INCOMPLETE
                                                                           : null;
            }
        }
    }
}
