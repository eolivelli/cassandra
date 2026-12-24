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

package org.apache.cassandra.distributed.test;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IIsolatedExecutor;
import org.apache.cassandra.distributed.api.IMessage;
import org.apache.cassandra.distributed.impl.Instance;
import org.apache.cassandra.index.StubIndex;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.utils.FBUtilities;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Every answer of a replica to a write carries the pressure of the indexes that report it, through real messaging:
 * on a table written only with LWTs, with both variants of Paxos, and on a table written at {@code QUORUM}. The answers
 * for a table whose index does not report carry no entry.
 */
public class IndexReplicaPressureTest extends TestBaseImpl
{
    private static final String PARAM = "index.pressure";

    @Test
    public void paxosV1() throws IOException
    {
        everyAnswerCarriesThePressure("v1");
    }

    @Test
    public void paxosV2() throws IOException
    {
        everyAnswerCarriesThePressure("v2");
    }

    private static void everyAnswerCarriesThePressure(String variant) throws IOException
    {
        try (Cluster cluster = init(Cluster.build(2).withConfig(c -> c.set("paxos_variant", variant)).start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v text)"));
            cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX ON %s.t(v) USING '" + PressureIndex.class.getName()
                                              + "'"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.silent (k int PRIMARY KEY, v text)"));
            cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX ON %s.silent(v) USING '"
                                              + StubIndex.class.getName() + "'"));

            for (int i = 0; i < 10; i++)
            {
                cluster.get(1).runOnInstance(() -> PressureIndex.fromPeers.set(0));
                // the commit at QUORUM waits for the answer of node 2, which is read before its callback
                String insert = withKeyspace("INSERT INTO %s.t (k, v) VALUES (?, 'x') IF NOT EXISTS");
                Object[][] rows = cluster.coordinator(1).execute(insert, ConsistencyLevel.QUORUM, i);
                assertEquals(true, rows[0][0]);
                assertTrue("LWT " + i, fromPeers(cluster) >= 1);
            }

            // plain writes, sent as MUTATION_REQ
            AtomicInteger withEntry = new AtomicInteger();
            AtomicInteger answers = new AtomicInteger();
            cluster.filters().inbound().verbs(Verb.MUTATION_RSP.id).to(1).messagesMatching((from, to, message) -> {
                answers.incrementAndGet();
                if (cluster.get(1).callsOnInstance(hasEntry(message)).call())
                    withEntry.incrementAndGet();
                return false;
            }).drop();
            for (int i = 0; i < 10; i++)
            {
                cluster.get(1).runOnInstance(() -> PressureIndex.fromPeers.set(0));
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, v) VALUES (?, 'y')"),
                                               ConsistencyLevel.QUORUM, i);
                assertTrue("write " + i, fromPeers(cluster) >= 1);
            }
            assertEquals(answers.get(), withEntry.get());
            assertTrue(answers.get() >= 10);

            withEntry.set(0);
            answers.set(0);
            for (int i = 0; i < 10; i++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.silent (k, v) VALUES (?, 'y')"),
                                               ConsistencyLevel.QUORUM, i);
            assertTrue(answers.get() >= 10);
            assertEquals(0, withEntry.get());
        }
    }

    private static int fromPeers(Cluster cluster)
    {
        return cluster.get(1).callOnInstance(() -> PressureIndex.fromPeers.get());
    }

    private static IIsolatedExecutor.SerializableCallable<Boolean> hasEntry(IMessage message)
    {
        return () -> {
            Map<String, byte[]> params = Instance.deserializeMessage(message).header.customParams();
            return params != null && params.containsKey(PARAM);
        };
    }

    /** Reports a pressure for every write, and counts the pressures received from other nodes. */
    public static class PressureIndex extends StubIndex
    {
        static final AtomicInteger fromPeers = new AtomicInteger();

        public PressureIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public boolean reportsPressure()
        {
            return true;
        }

        @Override
        public ReportedPressure reportedPressure(PartitionUpdate update)
        {
            return new ReportedPressure(new Range<>(new LongToken(0), new LongToken(1)), 70);
        }

        @Override
        public void onReplicaPressure(InetAddressAndPort replica, ReportedPressure pressure)
        {
            if (!replica.equals(FBUtilities.getBroadcastAddressAndPort()) && pressure.percent == 70)
                fromPeers.incrementAndGet();
        }
    }
}
