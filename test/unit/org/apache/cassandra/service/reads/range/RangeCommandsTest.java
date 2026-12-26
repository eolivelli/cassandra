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

package org.apache.cassandra.service.reads.range;

import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;

import com.google.common.collect.Iterators;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.db.AbstractReadCommandBuilder;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.MessageParams;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.partitions.CachedPartition;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexReadRequest;
import org.apache.cassandra.index.IndexReadResult;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.StubIndex;
import org.apache.cassandra.index.StubIndexGroup;
import org.apache.cassandra.locator.IEndpointSnitch;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.SimpleSnitch;
import org.apache.cassandra.net.ParamType;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.Clock;

import static org.apache.cassandra.config.CassandraRelevantProperties.MAX_CONCURRENT_RANGE_REQUESTS;
import static org.apache.cassandra.db.ConsistencyLevel.ONE;
import static org.apache.cassandra.db.ConsistencyLevel.QUORUM;
import static org.apache.cassandra.service.QueryInfoTracker.*;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Tests for {@link RangeCommands}.
 */
public class RangeCommandsTest extends CQLTester
{

    static WithProperties properties;
    private static final int MAX_CONCURRENCY_FACTOR = 4;

    @BeforeClass
    public static void defineSchema() throws ConfigurationException
    {
        properties = new WithProperties().set(MAX_CONCURRENT_RANGE_REQUESTS, MAX_CONCURRENCY_FACTOR);
        // reads grouped by replica reach the replicas, this node included, through messaging
        requireNetwork();
    }

    @AfterClass
    public static void cleanup()
    {
        properties.close();
    }

    @Test
    public void tesConcurrencyFactor()
    {
        new TokenUpdater().withTokens("127.0.0.1", 1, 2)
                          .withTokens("127.0.0.2", 3, 4)
                          .update();

        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        Keyspace keyspace = Keyspace.open(KEYSPACE);
        ColumnFamilyStore cfs = keyspace.getColumnFamilyStore(table);

        // verify that a low concurrency factor is not capped by the max concurrency factor
        PartitionRangeReadCommand command = command(cfs, 50, 50);
        try (RangeCommandIterator partitions = RangeCommands.rangeCommandIterator(command, ONE, Dispatcher.RequestTime.forImmediateExecution(), ReadTracker.NOOP);
             ReplicaPlanIterator ranges = new ReplicaPlanIterator(command.dataRange().keyRange(), command.indexQueryPlan(), keyspace, ONE))
        {
            assertEquals(2, partitions.concurrencyFactor());
            assertEquals(MAX_CONCURRENCY_FACTOR, partitions.maxConcurrencyFactor());
            assertEquals(5, ranges.size());
        }

        // verify that a high concurrency factor is capped by the max concurrency factor
        command = command(cfs, 1000, 50);
        try (RangeCommandIterator partitions = RangeCommands.rangeCommandIterator(command, ONE, Dispatcher.RequestTime.forImmediateExecution(), ReadTracker.NOOP);
             ReplicaPlanIterator ranges = new ReplicaPlanIterator(command.dataRange().keyRange(), command.indexQueryPlan(), keyspace, ONE))
        {
            assertEquals(MAX_CONCURRENCY_FACTOR, partitions.concurrencyFactor());
            assertEquals(MAX_CONCURRENCY_FACTOR, partitions.maxConcurrencyFactor());
            assertEquals(5, ranges.size());
        }

        // with 0 estimated results per range the concurrency factor should be 1
        command = command(cfs, 1000, 0);
        try (RangeCommandIterator partitions = RangeCommands.rangeCommandIterator(command, ONE, Dispatcher.RequestTime.forImmediateExecution(), ReadTracker.NOOP);
             ReplicaPlanIterator ranges = new ReplicaPlanIterator(command.dataRange().keyRange(), command.indexQueryPlan(), keyspace, ONE))
        {
            assertEquals(1, partitions.concurrencyFactor());
            assertEquals(MAX_CONCURRENCY_FACTOR, partitions.maxConcurrencyFactor());
            assertEquals(5, ranges.size());
        }
    }

    @Before
    public void resetRounds()
    {
        RoundsIndex.resetFlags();
    }

    /**
     * A plan of a read grouped by replica that asks for one round gets all the ranges at once, beyond the cap of
     * concurrent range requests; the others keep the cap.
     */
    @Test
    public void oneRoundForTheGroupedPlansThatAsk()
    {
        ColumnFamilyStore cfs = roundsTable(RoundsIndex.class.getName());
        RoundsIndex.grouped = true;
        for (boolean oneRound : new boolean[]{ false, true })
        {
            RoundsIndex.oneRound = oneRound;
            PartitionRangeReadCommand command = filterCommand(cfs);
            assertTrue(RangeCommandIterator.isGroupedByEndpoint(command));
            try (RangeCommandIterator partitions = iterator(command))
            {
                assertEquals(oneRound ? 5 : MAX_CONCURRENCY_FACTOR, partitions.maxConcurrencyFactor());
                assertEquals(oneRound ? 5 : 1, partitions.concurrencyFactor());
                assertTrue(roundsGroup(cfs).calls.to("runsInOneRound").contains(Collections.singletonList(command)));
            }
        }
    }

    /**
     * Without endpoint grouping the plan is not asked for one round, and the cap holds as for any other read.
     */
    @Test
    public void noOneRoundWithoutEndpointGrouping()
    {
        ColumnFamilyStore cfs = roundsTable(RoundsIndex.class.getName());
        RoundsIndex.oneRound = true;
        PartitionRangeReadCommand command = filterCommand(cfs);
        assertFalse(RangeCommandIterator.isGroupedByEndpoint(command));
        try (RangeCommandIterator partitions = iterator(command))
        {
            assertTrue(partitions instanceof NonGroupingRangeCommandIterator);
            assertEquals(MAX_CONCURRENCY_FACTOR, partitions.maxConcurrencyFactor());
            assertEquals(1, partitions.concurrencyFactor());
            assertTrue(roundsGroup(cfs).calls.to("runsInOneRound").isEmpty());
        }
    }

    /**
     * A plan is asked for the replicas of each range. Adjacent ranges read by the same replicas in another order are
     * merged, but not for a plan with stop positions.
     */
    @Test
    public void rangesOfOtherReplicaOrderAreNotMergedWithStopPositions() throws UnknownHostException
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.2");
        IEndpointSnitch snitch = DatabaseDescriptor.getEndpointSnitch();
        // keeps the replicas in the order of the ring
        DatabaseDescriptor.setEndpointSnitch(new SimpleSnitch());
        try
        {
            String keyspace = createKeyspace("CREATE KEYSPACE %s WITH replication = "
                                             + "{'class': 'SimpleStrategy', 'replication_factor': 2}");
            String table = createTable(keyspace, "CREATE TABLE %s (k int PRIMARY KEY, v int)");
            String index = createIndex(keyspace, String.format("CREATE CUSTOM INDEX ON %%s(v) USING '%s'",
                                                               RoundsIndex.class.getName()));
            // a replica whose index is not known to be built would be the last one of every range
            IndexStatusManager.instance.peerIndexStatus.put(peer,
                                                            Collections.singletonMap(keyspace + '.' + index,
                                                                                     Index.Status.BUILD_SUCCEEDED));
            new TokenUpdater().withTokens("127.0.0.1", 1, 2)
                              .withTokens("127.0.0.2", 3, 4)
                              .update();
            ColumnFamilyStore cfs = Keyspace.open(keyspace).getColumnFamilyStore(table);
            for (boolean stopPositions : new boolean[]{ false, true })
            {
                RoundsIndex.stopPositions = stopPositions;
                roundsGroup(cfs).calls.clear();
                Dispatcher.RequestTime time = Dispatcher.RequestTime.forImmediateExecution();
                try (RangeCommandIterator partitions = RangeCommands.rangeCommandIterator(filterCommand(cfs), QUORUM,
                                                                                          time, ReadTracker.NOOP))
                {
                    // up to 2, up to 4 and the end of the ring
                    assertEquals(stopPositions ? 3 : 1, Iterators.size(partitions.replicaPlans));
                    assertEquals(5, roundsGroup(cfs).calls.to("filterReplicas").size());
                }
            }
        }
        finally
        {
            IndexStatusManager.instance.peerIndexStatus.remove(peer);
            DatabaseDescriptor.setEndpointSnitch(snitch);
        }
    }

    /**
     * The ranges of a read that retries each of them are not joined, and its rounds and its requests are those of the
     * joined ones, at every concurrency.
     */
    @Test
    public void roundsOfRangesThatAreRetriedAreThoseOfTheJoinedOnes() throws UnknownHostException
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.2");
        IEndpointSnitch snitch = DatabaseDescriptor.getEndpointSnitch();
        // keeps the replicas in the order of the ring
        DatabaseDescriptor.setEndpointSnitch(new SimpleSnitch());
        try
        {
            String keyspace = createKeyspace("CREATE KEYSPACE %s WITH replication = "
                                             + "{'class': 'SimpleStrategy', 'replication_factor': 2}");
            String table = createTable(keyspace, "CREATE TABLE %s (k int PRIMARY KEY, v int)");
            String index = createIndex(keyspace, String.format("CREATE CUSTOM INDEX ON %%s(v) USING '%s'",
                                                               RoundsIndex.class.getName()));
            IndexStatusManager.instance.peerIndexStatus.put(peer,
                                                            Collections.singletonMap(keyspace + '.' + index,
                                                                                     Index.Status.BUILD_SUCCEEDED));
            // joined: the ranges up to 3, those up to 5, and the rest of the ring
            new TokenUpdater().withTokens("127.0.0.1", 1, 2, 3, 6)
                              .withTokens("127.0.0.2", 4, 5)
                              .update();
            PartitionRangeReadCommand command = filterCommand(Keyspace.open(keyspace).getColumnFamilyStore(table));
            RoundsIndex.stopPositions = true;
            for (int concurrency = 1; concurrency <= 7; concurrency++)
            {
                List<Integer> joined = new ArrayList<>();
                List<Integer> apart = new ArrayList<>();
                List<String> expected = rounds(command, keyspace, concurrency, false, joined);
                assertEquals(expected, rounds(command, keyspace, concurrency, true, apart));
                assertEquals(3, joined.stream().mapToInt(Integer::intValue).sum());
                assertEquals(7, apart.stream().mapToInt(Integer::intValue).sum());
            }
        }
        finally
        {
            IndexStatusManager.instance.peerIndexStatus.remove(peer);
            DatabaseDescriptor.setEndpointSnitch(snitch);
        }
    }

    /**
     * @param plans gets the number of plans of each round
     * @return the ranges read by each round, and the replicas of its first requests, one for each request
     */
    private static List<String> rounds(PartitionRangeReadCommand command, String keyspace, int concurrency,
                                       boolean retried, List<Integer> plans)
    {
        RoundsIndex.retried = retried;
        Keyspace ks = Keyspace.open(keyspace);
        Index.QueryPlan plan = command.indexQueryPlan();
        List<String> rounds = new ArrayList<>();
        ReplicaPlanIterator ranges = new ReplicaPlanIterator(command.dataRange().keyRange(), plan, ks, QUORUM);
        int count = ranges.size();
        try (EndpointGroupingRangeCommandIterator iterator = new EndpointGroupingRangeCommandIterator(
                 new ReplicaPlanMerger(ranges, plan, ks, QUORUM), command, concurrency, concurrency, count,
                 Dispatcher.RequestTime.forImmediateExecution(), ReadTracker.NOOP))
        {
            while (iterator.replicaPlans.hasNext())
            {
                List<ReplicaPlan.ForRangeRead> round = iterator.nextRound(retried);
                plans.add(round.size());
                List<InetAddressAndPort> requests = requests(command, round);
                assertEquals(new HashSet<>(requests).size(), requests.size());
                rounds.add(round.get(0).range().withNewRight(round.get(round.size() - 1).range().right) + " from " +
                           requests);
            }
        }
        return rounds;
    }

    /**
     * @return the replicas of the first requests of a round, which get no answer
     */
    private static List<InetAddressAndPort> requests(PartitionRangeReadCommand command,
                                                     List<ReplicaPlan.ForRangeRead> round)
    {
        List<InetAddressAndPort> requests = new ArrayList<>();
        StopPositionCoordinator.Transport transport = new StopPositionCoordinator.Transport()
        {
            @Override
            public void send(StopPositionCoordinator coordinator, StopPositionCoordinator.Request request)
            {
                requests.add(request.attempt.endpoint);
            }

            @Override
            public void sendCompletion(StopPositionCoordinator coordinator,
                                       BatchedReplicaFilteringProtection.CompletionRead read,
                                       StopPositionCoordinator.Attempt attempt)
            {
                throw new AssertionError("No replica has answered");
            }
        };
        try (StopPositionCoordinator coordinator =
                 new StopPositionCoordinator(command, round, 100, 1, transport,
                                             Dispatcher.RequestTime.forImmediateExecution(), ReadTracker.NOOP,
                                             ranges -> {}, Clock.Global::nanoTime))
        {
            coordinator.start(true);
        }
        return requests;
    }

    /**
     * An SAI range read is grouped by replica and keeps the cap of concurrent range requests.
     */
    @Test
    public void saiReadKeepsTheCap()
    {
        ColumnFamilyStore cfs = roundsTable("StorageAttachedIndex");
        PartitionRangeReadCommand command = filterCommand(cfs);
        try (RangeCommandIterator partitions = iterator(command))
        {
            assertTrue(partitions instanceof EndpointGroupingRangeCommandIterator);
            assertEquals(MAX_CONCURRENCY_FACTOR, partitions.maxConcurrencyFactor());
            assertEquals(MAX_CONCURRENCY_FACTOR, partitions.concurrencyFactor());
        }
    }

    private ColumnFamilyStore roundsTable(String indexClass)
    {
        new TokenUpdater().withTokens("127.0.0.1", 1, 2)
                          .withTokens("127.0.0.2", 3, 4)
                          .update();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        createIndex(String.format("CREATE CUSTOM INDEX ON %%s(v) USING '%s'", indexClass));
        return Keyspace.open(KEYSPACE).getColumnFamilyStore(currentTable());
    }

    private static PartitionRangeReadCommand filterCommand(ColumnFamilyStore cfs)
    {
        return (PartitionRangeReadCommand) Util.cmd(cfs).filterOn("v", Operator.EQ, 0).build();
    }

    private static RangeCommandIterator iterator(PartitionRangeReadCommand command)
    {
        return RangeCommands.rangeCommandIterator(command, ONE, Dispatcher.RequestTime.forImmediateExecution(),
                                                  ReadTracker.NOOP);
    }

    /**
     * The rows returned by a round count once toward the concurrency of the next round for a plan with stop positions,
     * and twice for the others, SAI included, as they always did; with and without grouping by replica.
     */
    @Test
    public void returnedRowsCountOnceForPlansWithStopPositions()
    {
        for (boolean grouped : new boolean[]{ false, true })
        {
            for (boolean stopPositions : new boolean[]{ false, true })
            {
                RoundsIndex.grouped = grouped;
                RoundsIndex.stopPositions = stopPositions;
                assertReturnedRowsCount(RoundsIndex.class.getName(), grouped, stopPositions ? 1 : 2);
            }
        }
        RoundsIndex.resetFlags();
        assertReturnedRowsCount("StorageAttachedIndex", true, 2);
    }

    private void assertReturnedRowsCount(String indexClass, boolean grouped, int factor)
    {
        RowsPerRange rows = rowsPerRange(indexClass);
        PartitionRangeReadCommand command = filterCommand(rows.cfs);
        // one range per round, and the rows of the last round are never counted
        try (RangeCommandIterator partitions = create(rows.cfs, command, 1, 1))
        {
            assertEquals(grouped, partitions instanceof EndpointGroupingRangeCommandIterator);
            assertEquals(rows.total(), Util.size(partitions));
            assertEquals(RowsPerRange.RANGES, partitions.batchesRequested());
            assertEquals(factor * (rows.total() - rows.inRange[RowsPerRange.RANGES - 1]), partitions.liveReturned());
        }
    }

    /**
     * Counted once, the rows of the first round make the next round as wide as the limit calls for; counted twice,
     * they make it narrower.
     */
    @Test
    public void nextRoundIsWiderForPlansWithStopPositions()
    {
        for (boolean grouped : new boolean[]{ false, true })
        {
            for (boolean stopPositions : new boolean[]{ false, true })
            {
                RoundsIndex.grouped = grouped;
                RoundsIndex.stopPositions = stopPositions;
                RowsPerRange rows = rowsPerRange(RoundsIndex.class.getName());
                int first = rows.inRange[0];
                assertTrue(first > 0 && rows.inRange[1] > 0);
                // counted once: (4r - r) / r = 3 ranges, all those left; counted twice: (4r - 2r) / 2r = 1
                PartitionRangeReadCommand command = (PartitionRangeReadCommand) Util.cmd(rows.cfs)
                                                                                   .filterOn("v", Operator.EQ, 0)
                                                                                   .withLimit(4 * first)
                                                                                   .build();
                try (RangeCommandIterator partitions = create(rows.cfs, command, 1, RowsPerRange.RANGES))
                {
                    // the rows count when they are read
                    for (int i = 0; i <= first; i++)
                    {
                        try (RowIterator partition = partitions.next())
                        {
                            assertEquals(1, Iterators.size(partition));
                        }
                    }
                    assertEquals(2, partitions.batchesRequested());
                    assertEquals(stopPositions ? 3 : 1, partitions.concurrencyFactor());
                }
            }
        }
    }

    private static RangeCommandIterator create(ColumnFamilyStore cfs,
                                               PartitionRangeReadCommand command,
                                               int concurrencyFactor,
                                               int maxConcurrencyFactor)
    {
        ReplicaPlanIterator replicaPlans = new ReplicaPlanIterator(command.dataRange().keyRange(),
                                                                   command.indexQueryPlan(),
                                                                   cfs.keyspace,
                                                                   ONE);
        return RangeCommandIterator.create(replicaPlans, command, concurrencyFactor, maxConcurrencyFactor,
                                           RowsPerRange.RANGES, Dispatcher.RequestTime.forImmediateExecution(),
                                           ReadTracker.NOOP);
    }

    /**
     * A table of this node with four ranges, indexed by the given class, and the rows written in each range.
     */
    private RowsPerRange rowsPerRange(String indexClass)
    {
        long[] tokens = { -5_000_000_000_000_000_000L, 0, 5_000_000_000_000_000_000L };
        new TokenUpdater().withTokens(tokens).update();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        createIndex(String.format("CREATE CUSTOM INDEX ON %%s(v) USING '%s'", indexClass));
        int[] inRange = new int[RowsPerRange.RANGES];
        for (int k = 0; k < 100; k++)
        {
            execute("INSERT INTO %s (k, v) VALUES (?, 0)", k);
            long token = Util.token(k).getLongValue();
            int range = 0;
            while (range < tokens.length && token > tokens[range])
                range++;
            inRange[range]++;
        }
        return new RowsPerRange(Keyspace.open(KEYSPACE).getColumnFamilyStore(currentTable()), inRange);
    }

    private static final class RowsPerRange
    {
        static final int RANGES = 4;

        final ColumnFamilyStore cfs;
        final int[] inRange;

        RowsPerRange(ColumnFamilyStore cfs, int[] inRange)
        {
            this.cfs = cfs;
            this.inRange = inRange;
        }

        int total()
        {
            int total = 0;
            for (int rows : inRange)
                total += rows;
            return total;
        }
    }

    @Test
    public void testEstimateResultsPerRange()
    {
        testEstimateResultsPerRange(1);
        testEstimateResultsPerRange(2);
    }

    private void testEstimateResultsPerRange(int rf)
    {
        String ks = createKeyspace(String.format("CREATE KEYSPACE %%s WITH replication={'class':'SimpleStrategy', 'replication_factor':%s}", rf));
        String table = createTable(ks, "CREATE TABLE %s (k int PRIMARY KEY, v int)");
        createIndex(String.format("CREATE CUSTOM INDEX ON %s.%s(v) USING '%s'", ks, table, MockedIndex.class.getName()));
        Keyspace keyspace = Keyspace.open(ks);
        ColumnFamilyStore cfs = Keyspace.open(ks).getColumnFamilyStore(table);

        setNumTokens(1);
        testEstimateResultsPerRange(keyspace, cfs, rf, 0, null, 0);
        testEstimateResultsPerRange(keyspace, cfs, rf, 1, null, 1);
        testEstimateResultsPerRange(keyspace, cfs, rf, 10, null, 10);
        testEstimateResultsPerRange(keyspace, cfs, rf, 100, null, 100);
        testEstimateResultsPerRange(keyspace, cfs, rf, 0, 0, 0);
        testEstimateResultsPerRange(keyspace, cfs, rf, 1, 0, 0);
        testEstimateResultsPerRange(keyspace, cfs, rf, 10, 0, 0);
        testEstimateResultsPerRange(keyspace, cfs, rf, 100, 0, 0);
        testEstimateResultsPerRange(keyspace, cfs, rf, 0, 1000, 1000);
        testEstimateResultsPerRange(keyspace, cfs, rf, 1, 1000, 1000);
        testEstimateResultsPerRange(keyspace, cfs, rf, 10, 1000, 1000);
        testEstimateResultsPerRange(keyspace, cfs, rf, 100, 1000, 1000);

        setNumTokens(5);
        testEstimateResultsPerRange(keyspace, cfs, rf, 0, null, 0);
        testEstimateResultsPerRange(keyspace, cfs, rf, 1, null, 0.2f);
        testEstimateResultsPerRange(keyspace, cfs, rf, 10, null, 2);
        testEstimateResultsPerRange(keyspace, cfs, rf, 100, null, 20);
        testEstimateResultsPerRange(keyspace, cfs, rf, 0, 0, 0);
        testEstimateResultsPerRange(keyspace, cfs, rf, 1, 0, 0);
        testEstimateResultsPerRange(keyspace, cfs, rf, 10, 0, 0);
        testEstimateResultsPerRange(keyspace, cfs, rf, 100, 0, 0);
        testEstimateResultsPerRange(keyspace, cfs, rf, 0, 1000, 200);
        testEstimateResultsPerRange(keyspace, cfs, rf, 1, 1000, 200);
        testEstimateResultsPerRange(keyspace, cfs, rf, 10, 1000, 200);
        testEstimateResultsPerRange(keyspace, cfs, rf, 100, 1000, 200);
    }

    private static void testEstimateResultsPerRange(Keyspace keyspace,
                                                    ColumnFamilyStore cfs,
                                                    int rf,
                                                    int commandEstimate,
                                                    Integer indexEstimate,
                                                    float expectedEstimate)
    {
        PartitionRangeReadCommand command = command(cfs, Integer.MAX_VALUE, commandEstimate, indexEstimate);
        assertEquals(expectedEstimate / rf, RangeCommands.estimateResultsPerRange(command, keyspace), 0);
    }

    private static PartitionRangeReadCommand command(ColumnFamilyStore cfs, int limit, int commandEstimate)
    {
        return command(cfs, limit, commandEstimate, null);
    }

    private static PartitionRangeReadCommand command(ColumnFamilyStore cfs, int limit, int commandEstimate, Integer indexEstimate)
    {
        AbstractReadCommandBuilder.PartitionRangeBuilder commandBuilder = Util.cmd(cfs);
        if (indexEstimate != null)
        {
            commandBuilder.filterOn("v", Operator.EQ, 0);
            MockedIndex.estimatedResultRows = indexEstimate;
        }
        PartitionRangeReadCommand command = (PartitionRangeReadCommand) commandBuilder.build();
        return command.withUpdatedLimit(new MockedDataLimits(DataLimits.cqlLimits(limit), commandEstimate));
    }

    private static void setNumTokens(int numTokens)
    {
        DatabaseDescriptor.getRawConfig().num_tokens = numTokens;
    }

    private static class MockedDataLimits extends DataLimits
    {
        private final DataLimits wrapped;
        private final int estimateTotalResults;

        public MockedDataLimits(DataLimits wrapped, int estimateTotalResults)
        {
            this.wrapped = wrapped;
            this.estimateTotalResults = estimateTotalResults;
        }

        @Override
        public float estimateTotalResults(ColumnFamilyStore cfs)
        {
            return estimateTotalResults;
        }

        @Override
        public Kind kind()
        {
            return wrapped.kind();
        }

        @Override
        public boolean isUnlimited()
        {
            return wrapped.isUnlimited();
        }

        @Override
        public boolean isDistinct()
        {
            return wrapped.isDistinct();
        }

        @Override
        public DataLimits forPaging(PageSize pageSize)
        {
            return wrapped.forPaging(pageSize);
        }

        @Override
        public DataLimits forPaging(PageSize pageSize, ByteBuffer lastReturnedKey, int lastReturnedKeyRemaining)
        {
            return wrapped.forPaging(pageSize, lastReturnedKey, lastReturnedKeyRemaining);
        }

        @Override
        public DataLimits forShortReadRetry(int toFetch)
        {
            return wrapped.forShortReadRetry(toFetch);
        }

        @Override
        public boolean hasEnoughLiveData(CachedPartition cached, long nowInSec, boolean countPartitionsWithOnlyStaticData, boolean enforceStrictLiveness)
        {
            return wrapped.hasEnoughLiveData(cached, nowInSec, countPartitionsWithOnlyStaticData, enforceStrictLiveness);
        }

        @Override
        public Counter newCounter(long nowInSec, boolean assumeLiveData, boolean countPartitionsWithOnlyStaticData, boolean enforceStrictLiveness)
        {
            return wrapped.newCounter(nowInSec, assumeLiveData, countPartitionsWithOnlyStaticData, enforceStrictLiveness);
        }

        @Override
        public int bytes()
        {
            return wrapped.bytes();
        }

        @Override
        public int rows()
        {
            return wrapped.rows();
        }

        @Override
        public int count()
        {
            return wrapped.count();
        }

        @Override
        public int perPartitionCount()
        {
            return wrapped.perPartitionCount();
        }

        @Override
        public DataLimits withoutState()
        {
            return wrapped.withoutState();
        }

        @Override
        public DataLimits withCountedLimit(int newCountedLimit)
        {
            return wrapped.withCountedLimit(newCountedLimit);
        }

        @Override
        public DataLimits withBytesLimit(int bytesLimit)
        {
            return wrapped.withBytesLimit(bytesLimit);
        }

        @Override
        public String toCQLString()
        {
            return wrapped.toCQLString();
        }
    }

    /**
     * An index whose plan asks for one round, uses stop positions, or answers reads grouped by replica, as the test
     * says.
     */
    public static final class RoundsIndex extends StubIndex
    {
        static volatile boolean oneRound;
        static volatile boolean stopPositions;
        static volatile boolean grouped;
        static volatile boolean retried;

        static void resetFlags()
        {
            oneRound = false;
            stopPositions = false;
            grouped = false;
            retried = false;
        }

        public RoundsIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public void register(IndexRegistry registry)
        {
            registry.registerIndex(this, new Index.Group.Key(this), RoundsGroup::new);
        }
    }

    static RoundsGroup roundsGroup(ColumnFamilyStore cfs)
    {
        for (Index.Group group : cfs.indexManager.listIndexGroups())
        {
            if (group instanceof RoundsGroup)
                return (RoundsGroup) group;
        }
        throw new AssertionError("No group of " + RoundsIndex.class.getSimpleName());
    }

    static final class RoundsGroup extends StubIndexGroup
    {
        private static final IndexReadResult COMPLETE = new IndexReadResult(null, Collections.emptyList(),
                                                                            Collections.emptyList(), 0);

        @Override
        public Index.QueryPlan queryPlanFor(RowFilter rowFilter)
        {
            Index index = getIndexes().iterator().next();
            for (RowFilter.Expression expression : rowFilter.expressions())
            {
                if (index.supportsExpression(expression))
                    return new RoundsPlan(index, index.getPostIndexQueryFilter(rowFilter));
            }
            return null;
        }

        private final class RoundsPlan extends StubQueryPlan
        {
            RoundsPlan(Index index, RowFilter postIndexFilter)
            {
                super(index, postIndexFilter);
            }

            @Override
            public boolean runsInOneRound(ReadCommand command)
            {
                super.runsInOneRound(command);
                return RoundsIndex.oneRound;
            }

            @Override
            public boolean usesStopPositions()
            {
                super.usesStopPositions();
                return RoundsIndex.stopPositions;
            }

            @Override
            public boolean retriesPerRange()
            {
                super.retriesPerRange();
                return RoundsIndex.retried;
            }

            @Override
            public boolean supportsMultiRangeReadCommand()
            {
                return RoundsIndex.grouped;
            }

            @Override
            public Index.Searcher searcherFor(ReadCommand command, IndexReadRequest request)
            {
                // the stub searcher reads all its ranges: the replica says so, as an index with stop positions must
                if (RoundsIndex.stopPositions)
                    MessageParams.add(ParamType.INDEX_READ_RESULT, COMPLETE);
                return super.searcherFor(command, request);
            }
        }
    }

    public static final class MockedIndex extends StubIndex
    {
        private static long estimatedResultRows = 0;

        public MockedIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public long getEstimatedResultRows()
        {
            return estimatedResultRows;
        }
    }
}
