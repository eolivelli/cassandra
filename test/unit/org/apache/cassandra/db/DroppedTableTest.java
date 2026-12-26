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
package org.apache.cassandra.db;

import java.io.IOException;
import java.util.Collections;
import java.util.function.Function;

import org.apache.commons.lang3.SerializationUtils;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.Test;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.unified.Controller;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.FilteredPartition;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.RequestExecutionException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.exceptions.TableNotFoundException;
import org.apache.cassandra.exceptions.UnknownTableException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.index.SingletonIndexQueryPlan;
import org.apache.cassandra.index.StubIndex;
import org.apache.cassandra.index.StubIndexGroup;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaProvider;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.CASRequest;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.paxos.Ballot;
import org.apache.cassandra.service.paxos.BallotGenerator;
import org.apache.cassandra.service.paxos.Commit;
import org.apache.cassandra.service.paxos.Paxos;
import org.apache.cassandra.service.paxos.PaxosState;
import org.apache.cassandra.service.reads.range.RangeCommands;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Requests that have the metadata of a table that is dropped while they run.
 */
public class DroppedTableTest extends CQLTester
{
    private static final Config.PaxosVariant[] PAXOS_VARIANTS = { Config.PaxosVariant.v1, Config.PaxosVariant.v2 };

    @Test
    public void testStoreOfADroppedTable()
    {
        TableMetadata table = createAndDrop();
        assertNotFound(() -> Keyspace.openAndGetStore(table), table);
        assertNotFound(() -> IndexRegistry.obtain(table), table);
        assertNotFound(() -> ColumnFamilyStore.metricsFor(table.id), table);
        assertThat(ColumnFamilyStore.metricsForIfPresent(table.id)).isNull();
    }

    @Test
    public void testReasonOnAReplica()
    {
        TableMetadata table = createAndDrop();
        assertThatThrownBy(() -> Keyspace.openAndGetStore(table))
            .satisfies(e -> assertThat(RequestFailureReason.forException(e))
                                .isEqualTo(RequestFailureReason.UNKNOWN_TABLE));
    }

    @Test
    public void testExecuteAfterTheDrop()
    {
        createIndexedTable();
        TableMetadata table = currentTableMetadata();
        SelectStatement select = select("SELECT * FROM %s WHERE expr(%s, 'x')");
        drop();
        assertNotFound(() -> select.getQuery(QueryOptions.DEFAULT, FBUtilities.nowInSeconds()), table);
    }

    /**
     * A replica reads the metadata of the table from the schema, and the table is dropped before the replica gets its
     * indexes.
     */
    @Test
    public void testDeserializeDuringTheDrop() throws IOException
    {
        createIndexedTable();
        TableMetadata table = currentTableMetadata();
        ReadQuery byIndex = select("SELECT * FROM %s WHERE expr(%s, 'x')").getQuery(QueryOptions.DEFAULT, 0);
        ReadQuery filtering = select("SELECT * FROM %s WHERE v = 1 ALLOW FILTERING").getQuery(QueryOptions.DEFAULT, 0);
        drop();

        SchemaProvider schema = mock(SchemaProvider.class);
        when(schema.getExistingTableMetadata(table.id)).thenReturn(table);
        ReadCommand.Serializer serializer = new ReadCommand.Serializer(schema);
        for (ReadQuery query : new ReadQuery[]{ byIndex, filtering })
        {
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                serializer.serialize((ReadCommand) query, out, MessagingService.current_version);
                DataInputBuffer in = new DataInputBuffer(out.toByteArray());
                assertThatThrownBy(() -> serializer.deserialize(in, MessagingService.current_version))
                    .isInstanceOfSatisfying(UnknownTableException.class, e -> assertThat(e.id).isEqualTo(table.id));
            }
        }
    }

    /**
     * The read has its rows when the table is dropped: only its latency is not recorded for the table.
     */
    @Test
    public void testPointReadThatEndsAfterTheDrop()
    {
        requireNetwork(); // the coordinator needs the ring to find the local replica
        createIndexedTable();
        String query = format("SELECT * FROM %s WHERE k = 0 AND expr(%s, 'x')");
        DroppingIndex.drop = this::drop;
        try
        {
            assertThat(QueryProcessor.execute(query, ConsistencyLevel.ONE)).hasSize(1);
            assertThat(DroppingIndex.drop).isNull();
        }
        finally
        {
            DroppingIndex.drop = null;
        }
    }

    @Test
    public void testRangeReadThatEndsAfterTheDrop()
    {
        requireNetwork();
        createIndexedTable();
        PartitionRangeReadCommand command =
            (PartitionRangeReadCommand) select("SELECT * FROM %s").getQuery(QueryOptions.DEFAULT, 0);
        try (PartitionIterator rows = RangeCommands.partitions(command, ConsistencyLevel.ONE,
                                                               Dispatcher.RequestTime.forImmediateExecution(),
                                                               QueryInfoTracker.ReadTracker.NOOP))
        {
            assertThat(rows.hasNext()).isTrue();
            rows.next().close();
            assertThat(rows.hasNext()).isFalse();
            drop();
        }
    }

    /**
     * The table is dropped after the Paxos round of the read, or before it with the second version of Paxos.
     */
    @Test
    public void testSerialReadThatEndsAfterTheDrop()
    {
        requireNetwork();
        for (Config.PaxosVariant variant : PAXOS_VARIANTS)
        {
            createIndexedTable();
            SinglePartitionReadCommand.Group group =
                (SinglePartitionReadCommand.Group) select("SELECT * FROM %s WHERE k = 0")
                                                       .getQuery(QueryOptions.DEFAULT, FBUtilities.nowInSeconds());
            Dispatcher.RequestTime requestTime = Dispatcher.RequestTime.forImmediateExecution();
            QueryInfoTracker.ReadTracker tracker = mock(QueryInfoTracker.ReadTracker.class);
            doAnswer(invocation -> {
                drop();
                return null;
            }).when(tracker).onReplicaPlan(any());
            withPaxos(variant, () -> assertThatThrownBy(() -> {
                if (variant == Config.PaxosVariant.v1)
                {
                    StorageProxy.read(group, ConsistencyLevel.SERIAL, ClientState.forInternalCalls(), requestTime,
                                      tracker);
                }
                else
                {
                    drop();
                    Paxos.read(group, ConsistencyLevel.SERIAL, requestTime);
                }
            }).as(variant.toString()).isInstanceOf(RequestExecutionException.class));
            assertThat(ColumnFamilyStore.metricsForIfPresent(group.metadata().id)).isNull();
        }
    }

    /**
     * The first proposal loses against another one, so that there is a contention to record, and the table is dropped
     * during the second one.
     */
    @Test
    public void testConditionalWriteThatEndsAfterTheDrop()
    {
        requireNetwork();
        for (Config.PaxosVariant variant : PAXOS_VARIANTS)
        {
            createIndexedTable();
            TableMetadata table = currentTableMetadata();
            DroppingRequest request = new DroppingRequest(table);
            withPaxos(variant, () -> {
                try (RowIterator current = StorageProxy.cas(KEYSPACE, table.name, request.key, request,
                                                            ConsistencyLevel.SERIAL, ConsistencyLevel.ONE,
                                                            ClientState.forInternalCalls(), FBUtilities.nowInSeconds(),
                                                            Dispatcher.RequestTime.forImmediateExecution()))
                {
                    assertThat(current).as("%s: the condition does not hold", variant).isNotNull();
                }
            });
            assertThat(request.proposals).as(variant.toString()).isEqualTo(2);
            assertThat(ColumnFamilyStore.metricsForIfPresent(table.id)).isNull();
        }
    }

    @Test
    public void testDroppedKeyspace()
    {
        String keyspace = createKeyspace("CREATE KEYSPACE %s WITH replication = " +
                                         "{'class': 'SimpleStrategy', 'replication_factor': 1}");
        String name = createTable(keyspace, "CREATE TABLE %s (k int PRIMARY KEY, v int)");
        TableMetadata table = Schema.instance.getTableMetadata(keyspace, name);
        schemaChange("DROP KEYSPACE " + keyspace);

        assertNotFound(() -> Keyspace.openAndGetStore(table), table);
        assertNotFound(() -> IndexRegistry.obtain(table), table);
        assertNotFound(() -> ColumnFamilyStore.metricsFor(table.id), table);
        assertThat(ColumnFamilyStore.metricsForIfPresent(table.id)).isNull();
        assertThatThrownBy(() -> Keyspace.open(keyspace)).isInstanceOf(InvalidRequestException.class);
    }

    /**
     * The store of a dropped table goes before its metadata.
     */
    @Test
    public void testCleanupOfTheControllerConfigDuringTheDrop() throws IOException
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        TableMetadata table = currentTableMetadata();
        File config = Controller.getControllerConfigPath(table);
        config.parent().createDirectoriesIfNotExists();
        FileUtils.write(config, Collections.singletonList("{}"));
        Keyspace keyspace = Keyspace.open(KEYSPACE);
        keyspace.dropCf(table.id, false);
        try
        {
            assertThat(Schema.instance.getTableMetadata(table.id)).isNotNull();
            CompactionManager.cleanupControllerConfig();
            assertThat(config.exists()).isFalse();
        }
        finally
        {
            keyspace.initCf(Schema.instance.getTableMetadataRef(table.id), false);
        }
    }

    /**
     * JMX sends the exceptions to its clients.
     */
    @Test
    public void testSerializable()
    {
        TableNotFoundException e = new TableNotFoundException(TableId.generate());
        assertThat(((Exception) SerializationUtils.roundtrip(e))).hasMessage(e.getMessage());
    }

    private static void withPaxos(Config.PaxosVariant variant, Runnable action)
    {
        Config.PaxosVariant previous = Paxos.getPaxosVariant();
        Paxos.setPaxosVariant(variant);
        try
        {
            action.run();
        }
        finally
        {
            Paxos.setPaxosVariant(previous);
        }
    }

    private void createIndexedTable()
    {
        createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c))");
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(v) USING '%s'",
                                  indexName(), DroppingIndex.class.getName()));
        execute("INSERT INTO %s (k, c, v) VALUES (0, 0, 1)");
    }

    private TableMetadata createAndDrop()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        TableMetadata table = currentTableMetadata();
        drop();
        return table;
    }

    private void drop()
    {
        dropTable("DROP TABLE %s");
    }

    private String indexName()
    {
        return currentTable() + "_idx";
    }

    private String format(String query)
    {
        return String.format(query, KEYSPACE + '.' + currentTable(), indexName());
    }

    private SelectStatement select(String query)
    {
        return (SelectStatement) QueryProcessor.parseStatement(format(query), ClientState.forInternalCalls());
    }

    private static void assertNotFound(ThrowingCallable request, TableMetadata table)
    {
        assertThatThrownBy(request).isInstanceOfSatisfying(TableNotFoundException.class,
                                                           e -> assertThat(e.id).isEqualTo(table.id));
    }

    /**
     * Runs an action on the coordinator when a read has its rows.
     */
    public static final class DroppingIndex extends StubIndex
    {
        private static volatile Runnable drop;

        public DroppingIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public void register(IndexRegistry registry)
        {
            registry.registerIndex(this, new Index.Group.Key(this), DroppingGroup::new);
        }
    }

    private static final class DroppingGroup extends StubIndexGroup
    {
        @Override
        public Index.QueryPlan queryPlanFor(RowFilter filter)
        {
            Index index = getIndexes().iterator().next();
            for (RowFilter.Expression expression : filter.expressions())
            {
                if (index.supportsExpression(expression))
                    return new DroppingPlan(index, index.getPostIndexQueryFilter(filter));
            }
            return null;
        }
    }

    private static final class DroppingPlan extends SingletonIndexQueryPlan
    {
        private DroppingPlan(Index index, RowFilter postIndexFilter)
        {
            super(index, postIndexFilter);
        }

        @Override
        public Function<PartitionIterator, PartitionIterator> postProcessor(ReadCommand command)
        {
            Runnable action = DroppingIndex.drop;
            DroppingIndex.drop = null;
            if (action != null)
                action.run();
            return rows -> rows;
        }
    }

    private final class DroppingRequest implements CASRequest
    {
        private final TableMetadata table;
        private final DecoratedKey key;
        private int proposals;

        private DroppingRequest(TableMetadata table)
        {
            this.table = table;
            key = table.partitioner.decorateKey(Int32Type.instance.decompose(0));
        }

        @Override
        public SinglePartitionReadCommand readCommand(long nowInSec)
        {
            return SinglePartitionReadCommand.fullPartitionRead(table, nowInSec, key);
        }

        @Override
        public boolean appliesTo(FilteredPartition current)
        {
            proposals++;
            if (proposals == 1)
            {
                Ballot newer = BallotGenerator.Global.nextBallot(Ballot.Flag.GLOBAL);
                assertThat(PaxosState.legacyPrepare(Commit.newPrepare(key, table, newer)).promised).isTrue();
                return true;
            }
            drop();
            return false;
        }

        @Override
        public PartitionUpdate makeUpdates(FilteredPartition current, ClientState clientState, Ballot ballot)
        {
            return new RowUpdateBuilder(table, ballot.unixMicros(), key).clustering(0).add("v", 2)
                                                                        .buildUpdate();
        }
    }
}
