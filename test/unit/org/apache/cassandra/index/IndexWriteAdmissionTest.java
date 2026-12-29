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

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.Statement;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import com.datastax.driver.core.exceptions.OverloadedException;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.FilteredPartition;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.metrics.ClientRequestsMetricsProvider;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.CASRequest;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.paxos.Ballot;
import org.apache.cassandra.service.paxos.BallotGenerator;
import org.apache.cassandra.service.paxos.Commit;
import org.apache.cassandra.service.paxos.Paxos;
import org.apache.cassandra.service.paxos.PaxosState;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The coordinator of a client write asks the indexes of the table whether they admit it: a conditional write once,
 * before its Paxos round starts, any other write before each update is validated.
 */
public class IndexWriteAdmissionTest extends CQLTester
{
    private static final Config.PaxosVariant[] PAXOS_VARIANTS = { Config.PaxosVariant.v1, Config.PaxosVariant.v2 };
    private static final String REFUSED = "refused by the index";
    private static final String INSERT = "INSERT INTO %s (k, v) VALUES (1, 1)";
    private static final String CONDITIONAL_INSERT = INSERT + " IF NOT EXISTS";
    private static final String CONDITIONAL_BATCH = "BEGIN BATCH " +
                                                    "INSERT INTO %1$s (k, v) VALUES (1, 1) IF NOT EXISTS; " +
                                                    "UPDATE %1$s SET w = 1 WHERE k = 1; " +
                                                    "APPLY BATCH";

    /** The calls that the index received, with the Paxos rounds that the replica had prepared by then. */
    private static final List<String> received = new CopyOnWriteArrayList<>();
    private static final int NONE = 0;
    private static volatile int refusedKey = NONE;

    public static class AdmittingIndex extends StubIndex
    {
        private final ColumnFamilyStore table;

        public AdmittingIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
            table = baseCfs;
        }

        private void add(String call, DecoratedKey key)
        {
            received.add(call + ' ' + Int32Type.instance.compose(key.getKey()) + ", prepared " + prepared(table));
        }

        @Override
        public void admitWrite(DecoratedKey key, ClientState state)
        {
            add("admit", key);
            if (Int32Type.instance.compose(key.getKey()) == refusedKey)
                throw new org.apache.cassandra.exceptions.OverloadedException(REFUSED);
        }

        @Override
        public void validate(PartitionUpdate update, ClientState state)
        {
            add("validate", update.partitionKey());
        }
    }

    private Config.PaxosVariant paxosVariant;

    @BeforeClass
    public static void setUpNetwork()
    {
        requireNetwork();
    }

    @Before
    public void setUpTable()
    {
        paxosVariant = Paxos.getPaxosVariant();
        createIndexedTable();
    }

    private void createIndexedTable()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
        createIndex("CREATE CUSTOM INDEX ON %s (v) USING '" + AdmittingIndex.class.getName() + '\'');
        received.clear();
        refusedKey = NONE;
    }

    @After
    public void restorePaxosVariant()
    {
        Paxos.setPaxosVariant(paxosVariant);
    }

    /** @return the Paxos rounds that this node has prepared for the table, as a replica */
    private static long prepared(ColumnFamilyStore table)
    {
        return table.metric.casPrepare.tableOrKeyspaceMetric().latency.getCount();
    }

    private void assertRefused(String statement)
    {
        assertRefused(statement, 1);
    }

    private void assertRefused(String statement, int key)
    {
        refusedKey = key;
        received.clear();
        assertThatThrownBy(() -> executeNet(statement)).isInstanceOf(OverloadedException.class)
                                                       .hasMessageContaining(REFUSED);
        refusedKey = NONE;
    }

    @Test
    public void testConditionalWritesV1() throws Throwable
    {
        testConditionalWrites(Config.PaxosVariant.v1);
    }

    @Test
    public void testConditionalWritesV2() throws Throwable
    {
        testConditionalWrites(Config.PaxosVariant.v2);
    }

    private static long unavailables()
    {
        return ClientRequestsMetricsProvider.instance.metrics(KEYSPACE).casWriteMetrics.unavailables.getCount();
    }

    private void testConditionalWrites(Config.PaxosVariant variant) throws Throwable
    {
        Paxos.setPaxosVariant(variant);
        for (String statement : List.of(CONDITIONAL_INSERT, CONDITIONAL_BATCH))
        {
            long before = prepared(getCurrentColumnFamilyStore());
            long unavailables = unavailables();
            assertRefused(statement);
            assertThat(unavailables()).isEqualTo(unavailables);
            assertThat(received).containsExactly("admit 1, prepared " + before);
            assertThat(prepared(getCurrentColumnFamilyStore())).isEqualTo(before);
            assertRows(execute("SELECT * FROM %s"));

            // the round that follows the admission only validates the update
            received.clear();
            executeNet(statement);
            assertThat(prepared(getCurrentColumnFamilyStore())).isEqualTo(before + 1);
            assertThat(received).containsExactly("admit 1, prepared " + before, "validate 1, prepared " + (before + 1));
            assertRowCount(execute("SELECT * FROM %s"), 1);

            execute("DELETE FROM %s WHERE k = 1");
        }
    }

    /** The client must not try again a write that can never succeed. */
    @Test
    public void testInvalidConsistencyLevel()
    {
        for (Config.PaxosVariant variant : PAXOS_VARIANTS)
        {
            Paxos.setPaxosVariant(variant);
            refusedKey = 1;
            for (String query : List.of(CONDITIONAL_INSERT, CONDITIONAL_BATCH))
            {
                Statement statement = new SimpleStatement(formatQuery(query))
                                      .setConsistencyLevel(com.datastax.driver.core.ConsistencyLevel.EACH_QUORUM);
                assertThatThrownBy(() -> sessionNet().execute(statement))
                .isInstanceOf(InvalidQueryException.class)
                .hasMessageContaining("EACH_QUORUM");
            }
            CASRequest request = new LosingRequest(currentTableMetadata());
            assertThatThrownBy(() -> cas(request, ConsistencyLevel.SERIAL, ConsistencyLevel.SERIAL))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("is not supported as conditional update commit consistency");
            assertThatThrownBy(() -> cas(request, ConsistencyLevel.QUORUM, ConsistencyLevel.ONE))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("Invalid consistency for conditional update");
            assertThat(received).isEmpty();
        }
    }

    /** The first proposal loses against another one, and the write is not admitted again for its second round. */
    @Test
    public void testAdmittedOnceForAllRounds()
    {
        for (Config.PaxosVariant variant : PAXOS_VARIANTS)
        {
            Paxos.setPaxosVariant(variant);
            createIndexedTable();
            LosingRequest request = new LosingRequest(currentTableMetadata());
            cas(request, ConsistencyLevel.SERIAL, ConsistencyLevel.ONE);
            assertThat(request.rounds).as(variant.toString()).isEqualTo(2);
            assertThat(received).as(variant.toString()).containsExactly("admit 1, prepared 0");
        }
    }

    private static void cas(CASRequest request, ConsistencyLevel consistencyForPaxos, ConsistencyLevel consistencyForCommit)
    {
        SinglePartitionReadCommand read = request.readCommand(FBUtilities.nowInSeconds());
        try (RowIterator current = StorageProxy.cas(KEYSPACE, read.metadata().name, read.partitionKey(), request,
                                                    consistencyForPaxos, consistencyForCommit,
                                                    ClientState.forInternalCalls(), FBUtilities.nowInSeconds(),
                                                    Dispatcher.RequestTime.forImmediateExecution()))
        {
            assertThat(current).as("the condition holds").isNull();
        }
    }

    /** A replica promises a newer ballot during the first round. */
    private static final class LosingRequest implements CASRequest
    {
        private final TableMetadata table;
        private final DecoratedKey key;
        private int rounds;

        private LosingRequest(TableMetadata table)
        {
            this.table = table;
            key = table.partitioner.decorateKey(Int32Type.instance.decompose(1));
        }

        @Override
        public SinglePartitionReadCommand readCommand(long nowInSec)
        {
            return SinglePartitionReadCommand.fullPartitionRead(table, nowInSec, key);
        }

        @Override
        public boolean appliesTo(FilteredPartition current)
        {
            rounds++;
            if (rounds == 1)
            {
                Ballot newer = BallotGenerator.Global.nextBallot(Ballot.Flag.GLOBAL);
                assertThat(PaxosState.legacyPrepare(Commit.newPrepare(key, table, newer)).promised).isTrue();
            }
            return true;
        }

        @Override
        public PartitionUpdate makeUpdates(FilteredPartition current, ClientState clientState, Ballot ballot)
        {
            return new RowUpdateBuilder(table, ballot.unixMicros(), key).add("v", 1).buildUpdate();
        }
    }

    @Test
    public void testOtherWrites() throws Throwable
    {
        String batch = "BEGIN UNLOGGED BATCH " +
                       "INSERT INTO %1$s (k, v) VALUES (1, 1); " +
                       "INSERT INTO %1$s (k, v) VALUES (2, 2); " +
                       "APPLY BATCH";
        assertRefused(INSERT);
        assertThat(received).containsExactly("admit 1, prepared 0");
        assertRefused(batch);
        assertThat(received).endsWith("admit 1, prepared 0");
        assertRows(execute("SELECT * FROM %s"));

        received.clear();
        executeNet(INSERT);
        assertThat(received).containsExactly("admit 1, prepared 0", "validate 1, prepared 0");
        received.clear();
        executeNet(batch);
        assertThat(received).hasSize(4)
                            .containsSubsequence("admit 1, prepared 0", "validate 1, prepared 0")
                            .containsSubsequence("admit 2, prepared 0", "validate 2, prepared 0");
    }

    @Test
    public void testLoggedBatchRefusedForOnePartition() throws Throwable
    {
        for (int key = 1; key <= 2; key++)
        {
            assertRefused("BEGIN BATCH " +
                          "INSERT INTO %1$s (k, v) VALUES (1, 1); " +
                          "INSERT INTO %1$s (k, v) VALUES (2, 2); " +
                          "APPLY BATCH", key);
            assertThat(received).contains("admit " + key + ", prepared 0");
            assertRows(execute("SELECT * FROM %s"));
        }
    }

    /** The variants of the validation without a deadline ask the index too. */
    @Test
    public void testValidationWithoutDeadline()
    {
        PartitionUpdate update = new RowUpdateBuilder(currentTableMetadata(), 0, 1).add("v", 1).buildUpdate();
        new Mutation(update).validateIndexedColumns(ClientState.forInternalCalls());
        assertThat(received).containsExactly("admit 1, prepared 0", "validate 1, prepared 0");
    }

    /** An internal conditional write runs no Paxos round, and is admitted like the others. */
    @Test
    public void testInternalConditionalWrites() throws Throwable
    {
        for (String statement : List.of(CONDITIONAL_INSERT, CONDITIONAL_BATCH))
        {
            refusedKey = 1;
            assertThatThrownBy(() -> execute(statement))
            .isInstanceOf(org.apache.cassandra.exceptions.OverloadedException.class);
            refusedKey = NONE;
            assertRows(execute("SELECT * FROM %s"));

            received.clear();
            execute(statement);
            assertThat(received).containsExactly("admit 1, prepared 0", "validate 1, prepared 0");
            execute("DELETE FROM %s WHERE k = 1");
        }
    }
}
