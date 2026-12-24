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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.paxos.Paxos;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The coordinator of a write gives the indexes that validate its updates the deadline of the request: one for every
 * update of a statement or a batch.
 */
public class IndexValidationDeadlineTest extends CQLTester
{
    private static final List<Long> deadlines = new CopyOnWriteArrayList<>();
    private static final AtomicInteger withoutDeadline = new AtomicInteger();

    public static class DeadlineIndex extends StubIndex
    {
        public DeadlineIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public void validate(PartitionUpdate update, ClientState state)
        {
            withoutDeadline.incrementAndGet();
        }

        @Override
        public void validate(PartitionUpdate update, ClientState state, long deadlineNanos)
        {
            deadlines.add(deadlineNanos);
        }
    }

    private Config.PaxosVariant paxosVariant;

    @BeforeClass
    public static void setUpNetwork()
    {
        requireNetwork();
    }

    @Before
    public void clear()
    {
        deadlines.clear();
        withoutDeadline.set(0);
        paxosVariant = DatabaseDescriptor.getPaxosVariant();
    }

    @After
    public void restorePaxosVariant()
    {
        Paxos.setPaxosVariant(paxosVariant);
    }

    private String createIndexedTable()
    {
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        createIndex("CREATE CUSTOM INDEX ON %s (v) USING '" + DeadlineIndex.class.getName() + '\'');
        return table;
    }

    @Test
    public void testStatement()
    {
        createIndexedTable();
        long before = nanoTime();
        executeNet("UPDATE %s SET v = 1 WHERE k IN (1, 2)");
        assertOneDeadline(2, before, nanoTime(), DatabaseDescriptor.getWriteRpcTimeout(TimeUnit.NANOSECONDS));
    }

    @Test
    public void testInternalStatement() throws Throwable
    {
        createIndexedTable();
        long before = nanoTime();
        execute("UPDATE %s SET v = 1 WHERE k IN (1, 2, 3)");
        assertOneDeadline(3, before, nanoTime(), DatabaseDescriptor.getWriteRpcTimeout(TimeUnit.NANOSECONDS));
    }

    @Test
    public void testSingleTableBatch()
    {
        createIndexedTable();
        long before = nanoTime();
        executeNet("BEGIN UNLOGGED BATCH " +
                   "INSERT INTO %1$s (k, v) VALUES (1, 1); " +
                   "INSERT INTO %1$s (k, v) VALUES (2, 2); " +
                   "INSERT INTO %1$s (k, v) VALUES (3, 3); " +
                   "APPLY BATCH");
        assertOneDeadline(3, before, nanoTime(), DatabaseDescriptor.getWriteRpcTimeout(TimeUnit.NANOSECONDS));
    }

    @Test
    public void testMultiTableBatch()
    {
        String first = createIndexedTable();
        String second = createIndexedTable();
        long before = nanoTime();
        executeNet(String.format("BEGIN BATCH " +
                                 "INSERT INTO %1$s.%2$s (k, v) VALUES (1, 1); " +
                                 "INSERT INTO %1$s.%2$s (k, v) VALUES (2, 2); " +
                                 "INSERT INTO %1$s.%3$s (k, v) VALUES (1, 1); " +
                                 "APPLY BATCH", KEYSPACE, first, second));
        assertOneDeadline(3, before, nanoTime(), DatabaseDescriptor.getWriteRpcTimeout(TimeUnit.NANOSECONDS));
    }

    @Test
    public void testLightweightTransactionV1()
    {
        testLightweightTransaction(Config.PaxosVariant.v1);
    }

    @Test
    public void testLightweightTransactionV2()
    {
        testLightweightTransaction(Config.PaxosVariant.v2);
    }

    private void testLightweightTransaction(Config.PaxosVariant variant)
    {
        Paxos.setPaxosVariant(variant);
        createIndexedTable();
        long before = nanoTime();
        executeNet("INSERT INTO %s (k, v) VALUES (1, 1) IF NOT EXISTS");
        assertOneDeadline(1, before, nanoTime(), DatabaseDescriptor.getCasContentionTimeout(TimeUnit.NANOSECONDS));
    }

    @Test
    public void testInternalConditionalStatement() throws Throwable
    {
        // an internal LWT runs no Paxos round, and keeps the method without a deadline
        createIndexedTable();
        execute("INSERT INTO %s (k, v) VALUES (1, 1) IF NOT EXISTS");
        assertThat(withoutDeadline.get()).isEqualTo(1);
        assertThat(deadlines).isEmpty();
    }

    /**
     * Checks that the indexes validated the given number of updates, all with the deadline of the request.
     */
    private static void assertOneDeadline(int updates, long before, long after, long timeoutNanos)
    {
        assertThat(withoutDeadline.get()).isZero();
        assertThat(deadlines).hasSize(updates);
        long deadline = deadlines.get(0);
        assertThat(deadlines).containsOnly(deadline);
        // the client may stop waiting before the timeout of the request
        long nativeTimeoutNanos = DatabaseDescriptor.getNativeTransportTimeout(TimeUnit.NANOSECONDS);
        assertThat(deadline).isBetween(before + Math.min(timeoutNanos, nativeTimeoutNanos), after + timeoutNanos);
    }
}
