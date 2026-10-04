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

package org.apache.cassandra.distributed.test.dsecompat;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.PaxosRow;
import org.apache.cassandra.dsecompat.DseFixtures.Statement;
import org.apache.cassandra.service.paxos.Ballot;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.QUORUM;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.SERIAL;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A cluster of this software holding, on every node, the Paxos state DSE 6.8.65 left in {@code system.paxos}
 * ({@link DseFixtures#paxosRows()}, the replicas of an upgraded lab cluster, with their ballots moved to an hour ago):
 * Paxos repair completes without errors, commits an accepted proposal of an upgraded coordinator and leaves those DSE
 * proposed to the next lightweight transaction (Paxos v1) or loses them (Paxos v2); a row of a DSE version this
 * software does not know, removed with the runbook's remedy and flushed, leaves the repairs and the lightweight
 * transactions of its partition working; and lightweight transactions on those partitions work through every
 * coordinator, in {@code DSE_6} and in {@code NONE}.
 */
public class DsePaxosStateTest extends TestBaseImpl
{
    /** What the lab logged on every LWT or Paxos repair of such a partition before the fix. */
    private static final String DECODING_ERRORS = "AssertionError|VIntOutOfRangeException|Failed paxos prepare locally|" +
                                                  "Failing paxos cleanup|Cannot decode system.paxos";

    @After
    public void clearTrieVersion()
    {
        // an instance in DSE_6 sets the property in the JVM it shares with the other instances
        TRIE_INDEX_FORMAT_VERSION.clearValue(); // checkstyle: suppress nearby 'clearValueSystemPropertyUsage'
    }

    @Test
    public void paxosV1InDse6() throws Throwable
    {
        repairAndLwtOnDsePaxosState(false, c -> c.set("internode_compatibility_mode", "DSE_6")
                                                 .set("storage_compatibility_mode", "HCD_1")
                                                 .set("paxos_variant", "v1"));
    }

    @Test
    public void paxosV1InNone() throws Throwable
    {
        repairAndLwtOnDsePaxosState(false, c -> c.set("paxos_variant", "v1"));
    }

    @Test
    public void paxosV2InNone() throws Throwable
    {
        repairAndLwtOnDsePaxosState(true, c -> c.set("paxos_variant", "v2"));
    }

    private static void repairAndLwtOnDsePaxosState(boolean paxosV2, Consumer<IInstanceConfig> config) throws Throwable
    {
        List<PaxosRow> rows = DseFixtures.paxosRowsOfAnHourAgo();
        List<PaxosRow> lwtRows = rows.stream().filter(r -> r.cfId.equals(DseFixtures.PAXOS_LWT_TABLE_ID)).collect(Collectors.toList());
        List<PaxosRow> emptyRounds = rows.stream().filter(r -> r.proposalBallot != null).collect(Collectors.toList());
        // two committed conditional batches of bbtest.t, left out of the state and saved on a quorum of the replicas (nodes 1
        // and 2) as accepted proposals, as when the commit got lost. The last digit of a ballot this software generates
        // carries the serial consistency of the round, GLOBAL for SERIAL; the ballots DSE generates end in 0, NONE. Paxos
        // repair completes the first, a round the upgraded third node of the lab coordinated at M3 and DSE replicas stored
        // with DSE's version; it skips the second, a round of a DSE coordinator.
        List<PaxosRow> batches = rows.stream()
                                     .filter(r -> r.cfId.equals(DseFixtures.PAXOS_COLLECTION_TABLE_ID) && r.proposalBallot == null)
                                     .collect(Collectors.toList());
        // a row stored with a DSE version this software does not know, not one of the rows the coordinators use below
        assertThat(emptyRounds.size()).isGreaterThan(4);
        PaxosRow unknown = emptyRounds.get(emptyRounds.size() - 1);
        PaxosRow fromUpgraded = batches.stream().filter(r -> r.casBatchValue().equals("cas-dse-node-3.lab")).findFirst().orElseThrow(AssertionError::new);
        PaxosRow fromDse = batches.stream().filter(r -> r.casBatchValue().equals("cas-dse-node-1.lab")).findFirst().orElseThrow(AssertionError::new);
        assertThat(Ballot.fromUuid(fromUpgraded.mostRecentCommitAt).flag()).isEqualTo(Ballot.Flag.GLOBAL);
        assertThat(Ballot.fromUuid(fromDse.mostRecentCommitAt).flag()).isEqualTo(Ballot.Flag.NONE);
        try (WithProperties properties = new WithProperties().clear(TRIE_INDEX_FORMAT_VERSION);
             Cluster cluster = Cluster.build(3).withConfig(c -> config.accept(c.with(NETWORK, GOSSIP))).start())
        {
            for (String statement : DseFixtures.paxosSchema(3))
                cluster.schemaChange(statement);
            for (PaxosRow row : lwtRows)
                cluster.coordinator(1).execute("INSERT INTO lab.lwt (id, v) VALUES (?, 2)", ALL, row.key());
            for (IInvokableInstance node : cluster)
                for (PaxosRow row : rows)
                    if (row != fromUpgraded && row != fromDse)
                        for (Statement statement : row.saveStatements(row == unknown ? DseFixtures.PAXOS_UNKNOWN_DSE_VERSION : row.mostRecentCommitVersion))
                            node.executeInternal(statement.cql, statement.values);
            for (PaxosRow accepted : new PaxosRow[]{ fromUpgraded, fromDse })
            {
                Statement proposal = accepted.saveCommitAsAcceptedProposal(accepted.mostRecentCommitVersion);
                for (int node = 1; node <= 2; node++)
                    cluster.get(node).executeInternal(proposal.cql, proposal.values);
            }
            // in sstables, as DSE left it
            for (IInvokableInstance node : cluster)
                node.nodetoolResult("flush", "system", "paxos").asserts().success();

            // the runbook's remedy for the row of a DSE version this software does not know, on every replica: delete it
            // above the timestamps of its cells, then flush (the flush failed on such a deleted row before the fix)
            for (IInvokableInstance node : cluster)
            {
                Object[][] writetimes = node.executeInternal("SELECT writetime(in_progress_ballot), writetime(in_progress_read_ballot), " +
                                                             "writetime(proposal_ballot), writetime(proposal_version), " +
                                                             "writetime(most_recent_commit_at) " +
                                                             "FROM system.paxos WHERE row_key = ? AND cf_id = ?", unknown.rowKey, unknown.cfId);
                assertThat(writetimes.length).isEqualTo(1);
                long[] cells = Arrays.stream(writetimes[0]).filter(Objects::nonNull).mapToLong(w -> (Long) w).toArray();
                Statement deletion = DseFixtures.paxosRowDeletion(unknown, cells);
                node.executeInternal(deletion.cql, deletion.values);
                node.nodetoolResult("flush", "system", "paxos").asserts().success();
            }

            // Paxos repair of every key, then the other repairs with their Paxos step: the lab's flood of AssertionErrors
            repairAndCheckLogs(cluster);
            Object[][] dseBatch = { row("u1", fromDse.casBatchValue()), row("u3", fromDse.casBatchValue()) };
            for (IInvokableInstance node : cluster)
            {
                // the first proposal was committed to every replica, by this software and at its version
                assertRows(node.executeInternal("SELECT ck, v FROM bbtest.t WHERE id = ?", fromUpgraded.key()),
                           row("u1", fromUpgraded.casBatchValue()), row("u3", fromUpgraded.casBatchValue()));
                Object[][] stored = node.executeInternal("SELECT most_recent_commit_version FROM system.paxos WHERE row_key = ? AND cf_id = ?",
                                                         fromUpgraded.rowKey, fromUpgraded.cfId);
                int ownVersion = node.callOnInstance(() -> StorageCompatibilityMode.current().storageMessagingVersion());
                assertRows(stored, row(ownVersion));
                // the second was left alone
                assertRows(node.executeInternal("SELECT ck, v FROM bbtest.t WHERE id = ?", fromDse.key()));
            }
            if (paxosV2)
            {
                // Paxos v2 ignores a proposal older than the Paxos repair of its range: DSE's accepted round is lost, which
                // is why the runbook keeps paxos_variant v1 until DSE's Paxos rows have expired
                assertRows(cluster.coordinator(3).execute("SELECT ck, v FROM bbtest.t WHERE id = ?", SERIAL, fromDse.key()));
            }
            else
            {
                // a serial read through the replica that did not accept it completes it, a read at ALL finds it everywhere
                assertRows(cluster.coordinator(3).execute("SELECT ck, v FROM bbtest.t WHERE id = ?", SERIAL, fromDse.key()), dseBatch);
                assertRows(cluster.coordinator(3).execute("SELECT ck, v FROM bbtest.t WHERE id = ?", ALL, fromDse.key()), dseBatch);
            }

            // serial reads and conditional updates through every coordinator
            for (int node = 1; node <= cluster.size(); node++)
            {
                int lwt = lwtRows.get(node).key();
                assertRows(cluster.coordinator(node).execute("SELECT v FROM lab.lwt WHERE id = ?", SERIAL, lwt), row(2));
                assertRows(cluster.coordinator(node).execute("UPDATE lab.lwt SET v = 3 WHERE id = ? IF v = 2", QUORUM, lwt), row(true));
                assertRows(cluster.coordinator(node).execute("SELECT v FROM lab.lwt WHERE id = ?", SERIAL, lwt), row(3));

                int collection = emptyRounds.get(node).key();
                assertRows(cluster.coordinator(node).execute("SELECT v FROM bbtest.t WHERE id = ?", SERIAL, collection));
                assertRows(cluster.coordinator(node).execute("INSERT INTO bbtest.t (id, ck, v) VALUES (?, 'u1', 'x') IF NOT EXISTS",
                                                             QUORUM, collection),
                           row(true));
            }

            // the partition of the deleted row takes lightweight transactions again
            assertRows(cluster.coordinator(1).execute("INSERT INTO bbtest.t (id, ck, v) VALUES (?, 'u1', 'x') IF NOT EXISTS", QUORUM, unknown.key()),
                       row(true));

            // and again over the state this software wrote back next to DSE's
            repairAndCheckLogs(cluster);
        }
    }

    private static void repairAndCheckLogs(Cluster cluster)
    {
        for (String keyspace : new String[]{ "lab", "bbtest" })
        {
            cluster.get(1).nodetoolResult("repair", "--paxos-only", keyspace).asserts().success();
            cluster.get(2).nodetoolResult("repair", "-full", keyspace).asserts().success();
            cluster.get(3).nodetoolResult("repair", keyspace).asserts().success(); // incremental
        }
        for (IInvokableInstance node : cluster)
            assertThat(node.logs().grep(DECODING_ERRORS).getResult()).describedAs("node " + node.config().num()).isEmpty();
    }
}
