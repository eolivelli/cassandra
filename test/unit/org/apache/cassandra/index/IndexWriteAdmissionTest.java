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

import com.datastax.driver.core.exceptions.OverloadedException;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.paxos.Paxos;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The coordinator of a client write asks the indexes of the table whether they admit it: a conditional write once,
 * before its Paxos round starts, any other write before each update is validated.
 */
public class IndexWriteAdmissionTest extends CQLTester
{
    private static final String REFUSED = "refused by the index";
    private static final String INSERT = "INSERT INTO %s (k, v) VALUES (1, 1)";
    private static final String CONDITIONAL_INSERT = INSERT + " IF NOT EXISTS";
    private static final String CONDITIONAL_BATCH = "BEGIN BATCH " +
                                                    "INSERT INTO %1$s (k, v) VALUES (1, 1) IF NOT EXISTS; " +
                                                    "UPDATE %1$s SET w = 1 WHERE k = 1; " +
                                                    "APPLY BATCH";

    /** The calls that the index received, with the Paxos rounds that the replica had prepared by then. */
    private static final List<String> received = new CopyOnWriteArrayList<>();
    private static volatile boolean refuses;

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
            if (refuses)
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
    public void createIndexedTable()
    {
        paxosVariant = Paxos.getPaxosVariant();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
        createIndex("CREATE CUSTOM INDEX ON %s (v) USING '" + AdmittingIndex.class.getName() + '\'');
        received.clear();
        refuses = false;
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
        refuses = true;
        received.clear();
        assertThatThrownBy(() -> executeNet(statement)).isInstanceOf(OverloadedException.class)
                                                       .hasMessageContaining(REFUSED);
        refuses = false;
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

    private void testConditionalWrites(Config.PaxosVariant variant) throws Throwable
    {
        Paxos.setPaxosVariant(variant);
        for (String statement : List.of(CONDITIONAL_INSERT, CONDITIONAL_BATCH))
        {
            long before = prepared(getCurrentColumnFamilyStore());
            assertRefused(statement);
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
        assertThat(received).hasSize(1);
        assertRows(execute("SELECT * FROM %s"));

        received.clear();
        executeNet(INSERT);
        assertThat(received).containsExactly("admit 1, prepared 0", "validate 1, prepared 0");
        received.clear();
        executeNet(batch);
        assertThat(received).containsExactlyInAnyOrder("admit 1, prepared 0", "validate 1, prepared 0",
                                                    "admit 2, prepared 0", "validate 2, prepared 0");
    }

    /** An internal conditional write runs no Paxos round, and is admitted like the others. */
    @Test
    public void testInternalConditionalWrites() throws Throwable
    {
        for (String statement : List.of(CONDITIONAL_INSERT, CONDITIONAL_BATCH))
        {
            refuses = true;
            assertThatThrownBy(() -> execute(statement))
            .isInstanceOf(org.apache.cassandra.exceptions.OverloadedException.class);
            refuses = false;
            assertRows(execute("SELECT * FROM %s"));

            received.clear();
            execute(statement);
            assertThat(received).containsExactly("admit 1, prepared 0", "validate 1, prepared 0");
            execute("DELETE FROM %s WHERE k = 1");
        }
    }
}
