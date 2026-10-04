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

package org.apache.cassandra.service.paxos.uncommitted;

import java.io.EOFException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import com.google.common.collect.Iterators;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.SimpleStatement;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.InternodeCompatibilityMode;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.BufferClustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.PaxosRow;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.paxos.Ballot;
import org.apache.cassandra.service.paxos.Commit;
import org.apache.cassandra.service.paxos.PaxosState;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.net.DseCompat.isUnknownStoredDseVersion;
import static org.apache.cassandra.net.DseCompat.storedDecodingVersion;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * The Paxos state DSE 6.8.65 left in {@code system.paxos} of a lab node ({@link DseFixtures#paxosRows()}) is read by
 * this software, in both {@code internode_compatibility_mode}s: the rows outlive the mode.
 */
public class DsePaxosRowsTest extends CQLTester
{
    private InternodeCompatibilityMode modeBefore;
    private Config.PaxosVariant variantBefore;

    @BeforeClass
    public static void setUpNetwork()
    {
        requireNetwork();
    }

    @Before
    public void createDseTables() throws Throwable
    {
        modeBefore = DatabaseDescriptor.getInternodeCompatibilityMode();
        variantBefore = DatabaseDescriptor.getPaxosVariant();
        for (String statement : DseFixtures.paxosSchema(1))
            schemaChange(statement.replaceFirst("^CREATE (KEYSPACE|TYPE|TABLE) ", "CREATE $1 IF NOT EXISTS "));
        execute("TRUNCATE lab.lwt");
        execute("TRUNCATE bbtest.t");
        Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME).getColumnFamilyStore(SystemKeyspace.PAXOS).truncateBlocking();
        // the Paxos state of recent keys is cached in memory, above system.paxos
        PaxosState.unsafeReset();
    }

    @After
    public void restore()
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(modeBefore);
        DatabaseDescriptor.setPaxosVariant(variantBefore);
        PaxosState.unsafeReset();
    }

    @Test
    public void decodingVersions()
    {
        // every messaging version of this software, and whatever else lies below DSE's range, is decoded as it is
        for (MessagingService.Version version : MessagingService.Version.values())
        {
            assertFalse(isUnknownStoredDseVersion(version.value));
            assertEquals(version.value, storedDecodingVersion(version.value));
        }
        for (int version : new int[]{ Integer.MIN_VALUE, -1, 0, 255 })
        {
            assertFalse(isUnknownStoredDseVersion(version));
            assertEquals(version, storedDecodingVersion(version));
        }
        // DSE 6.0 and 6.0.3 (WRITES at OSS_30), then 6.8.0 to 6.9.7 and later (WRITES at DSE_68)
        assertEquals(MessagingService.VERSION_40, storedDecodingVersion(256));
        assertEquals(MessagingService.VERSION_40, storedDecodingVersion(512));
        for (int version : new int[]{ 768, 1024, 1280, 1536 })
            assertEquals(MessagingService.VERSION_DSE_68, storedDecodingVersion(version));
        for (int version : new int[]{ 256, 512, 768, 1024, 1280, 1536 })
            assertFalse(isUnknownStoredDseVersion(version));
        assertEquals(DseFixtures.PAXOS_DSE_6_8_65_VERSION, DseCompat.DSE_681_VERSION);
        for (int version : new int[]{ 257, 1025, 1792, DseFixtures.PAXOS_UNKNOWN_DSE_VERSION, Integer.MAX_VALUE })
        {
            assertTrue(isUnknownStoredDseVersion(version));
            try
            {
                storedDecodingVersion(version);
                fail("decoded messaging version " + version);
            }
            catch (IllegalArgumentException e)
            {
                assertEquals("Not a DSE 6 messaging version: " + version, e.getMessage());
            }
        }
    }

    /** The empty-update check of the uncommitted tracker reads the flags past DSE's maximum timestamp. */
    @Test
    public void isEmptyAtDse68() throws Throwable
    {
        PaxosRow emptyRound = firstRow(r -> r.proposalBallot != null);
        PaxosRow lwt = firstRow(r -> r.cfId.equals(DseFixtures.PAXOS_LWT_TABLE_ID));
        DecoratedKey emptyKey = decorate(emptyRound);
        DecoratedKey lwtKey = decorate(lwt);
        DeserializationHelper.Flag local = DeserializationHelper.Flag.LOCAL;
        int dse68 = MessagingService.VERSION_DSE_68;

        assertTrue(PartitionUpdate.PartitionUpdateSerializer.isEmpty(emptyRound.proposal.duplicate(), local, emptyKey, dse68));
        assertFalse(PartitionUpdate.PartitionUpdateSerializer.isEmpty(lwt.mostRecentCommit.duplicate(), local, lwtKey, dse68));
        // the second node's form of the same update: the commit time as maximum timestamp instead of Long.MIN_VALUE
        ByteBuffer withTimestamp = ByteBuffer.allocate(emptyRound.proposal.remaining()).put(emptyRound.proposal.duplicate());
        withTimestamp.putLong(16, Ballot.fromUuid(emptyRound.mostRecentCommitAt).unixMicros()).flip();
        assertTrue(PartitionUpdate.PartitionUpdateSerializer.isEmpty(withTimestamp, local, emptyKey, dse68));
        assertTrue(PartitionUpdate.fromBytes(withTimestamp.duplicate(), dse68).isEmpty());
        // read as this software's own layout, the empty DSE update looks non-empty: the bug of the lab
        assertFalse(PartitionUpdate.PartitionUpdateSerializer.isEmpty(emptyRound.proposal.duplicate(), local, emptyKey, MessagingService.current_version));
        // the table id and the maximum timestamp only
        ByteBuffer truncated = lwt.mostRecentCommit.duplicate().limit(24);
        try
        {
            PartitionUpdate.PartitionUpdateSerializer.isEmpty(truncated, local, lwtKey, dse68);
            fail("read the flags of a 24-byte update");
        }
        catch (EOFException e)
        {
            // expected: nothing past the maximum timestamp
        }
    }

    /**
     * The fact behind the runbook's rule on Paxos repair: every ballot a DSE coordinator wrote ends in 0 (tenths of a
     * microsecond), which this software reads as no serial consistency; the ones ending in 2, SERIAL, are the rounds the
     * lab's third node coordinated at M3, when it already ran this software.
     */
    @Test
    public void ballotFlagsOfTheFixture() throws Throwable
    {
        int fromUpgraded = 0, fromDse = 0;
        for (PaxosRow row : DseFixtures.paxosRows())
        {
            boolean upgradedCoordinator = row.cfId.equals(DseFixtures.PAXOS_COLLECTION_TABLE_ID)
                                          && !isEmptyUpdate(row.mostRecentCommit, row.key())
                                          && row.casBatchValue().equals("cas-dse-node-3.lab");
            assertEquals(upgradedCoordinator ? Ballot.Flag.GLOBAL : Ballot.Flag.NONE, Ballot.fromUuid(row.mostRecentCommitAt).flag());
            if (row.proposalBallot != null)
                // the empty proposals the serial reads of the third node left after a DSE commit
                assertEquals(Ballot.Flag.GLOBAL, Ballot.fromUuid(row.proposalBallot).flag());
            if (upgradedCoordinator)
                fromUpgraded++;
            else
                fromDse++;
        }
        assertEquals(3, fromUpgraded);
        assertEquals(115, fromDse);
    }

    @Test
    public void loadsDse68PaxosStateInNone() throws Throwable
    {
        loadsDsePaxosState(InternodeCompatibilityMode.NONE, DseCompat.DSE_681_VERSION, false);
    }

    @Test
    public void loadsDse68PaxosStateInDse6() throws Throwable
    {
        loadsDsePaxosState(InternodeCompatibilityMode.DSE_6, DseCompat.DSE_681_VERSION, false);
    }

    /**
     * DSE 6.9.7 and later store 1536; their WRITES version is DSE_68 as for 6.8 (DSE's version matrix, A13 Q13.02), so the
     * 6.8.65 bytes stand for theirs. No row DSE 6.9 wrote has been captured yet: this checks the mapping, not DSE 6.9.
     */
    @Test
    public void loadsDse697TaggedPaxosState() throws Throwable
    {
        loadsDsePaxosState(InternodeCompatibilityMode.NONE, DseCompat.DSE_697_VERSION, false);
    }

    /** DSE 6.0 stores 256 and writes the update at OSS_30: the same bytes without the maximum timestamp. */
    @Test
    public void loadsDse60TaggedPaxosState() throws Throwable
    {
        loadsDsePaxosState(InternodeCompatibilityMode.NONE, DseCompat.DSE_60_VERSION, true);
    }

    private void loadsDsePaxosState(InternodeCompatibilityMode mode, int storedVersion, boolean withoutMaxTimestamp) throws Throwable
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(mode);
        List<PaxosRow> rows = DseFixtures.paxosRows();
        assertEquals(118, rows.size());
        int lwtRows = 0, committedValues = 0, emptyProposals = 0;
        for (PaxosRow fixture : rows)
        {
            PaxosRow row = withoutMaxTimestamp ? fixture.withoutMaxTimestamp() : fixture;
            savePaxosRow(row, storedVersion);
            TableMetadata metadata = Schema.instance.getTableMetadata(TableId.fromUUID(row.cfId));
            DecoratedKey key = decorate(row);
            // the state as a node read it on the day the fixture was taken, an hour after the last commit
            long nowInSec = TimeUnit.MICROSECONDS.toSeconds(Ballot.fromUuid(row.mostRecentCommitAt).unixMicros()) + 3600;
            PaxosState.Snapshot state = SystemKeyspace.loadPaxosState(key, metadata, nowInSec);

            assertTrue(state.committed instanceof Commit.CommittedWithTTL);
            assertEquals(Ballot.fromUuid(row.mostRecentCommitAt), state.committed.ballot);
            assertEquals(key, state.committed.update.partitionKey());
            assertEquals(metadata.id, state.committed.update.metadata().id);
            boolean emptyCommit = isEmptyUpdate(fixture.mostRecentCommit, row.key());
            assertEquals(emptyCommit, state.committed.update.isEmpty());
            if (!emptyCommit)
            {
                assertEquals(values(fixture), committedValues(state.committed.update));
                committedValues++;
            }

            if (row.proposalBallot != null)
            {
                // the rounds that changed nothing: an empty proposal accepted after an empty commit
                assertNotNull(state.accepted);
                assertTrue(state.accepted instanceof Commit.AcceptedWithTTL);
                assertEquals(Ballot.fromUuid(row.proposalBallot), state.accepted.ballot);
                assertTrue(state.accepted.update.isEmpty());
                emptyProposals++;
            }
            else
            {
                assertNull(state.accepted);
            }

            // what the uncommitted tracker and Paxos repair see: nothing in progress
            PaxosKeyState keyState = PaxosRows.getCommitState(key, paxosRow(key, row.cfId), null);
            assertNotNull(keyState);
            assertTrue(ByteBufferUtil.bytesToHex(row.rowKey) + " is not committed", keyState.committed);
            assertEquals(Ballot.fromUuid(row.proposalBallot != null ? row.proposalBallot : row.mostRecentCommitAt), keyState.ballot);
            lwtRows += row.cfId.equals(DseFixtures.PAXOS_LWT_TABLE_ID) ? 1 : 0;
        }
        assertEquals(100, lwtRows);
        assertEquals(109, committedValues);
        assertEquals(9, emptyProposals);
    }

    @Test
    public void unknownDseVersionIsRefused() throws Throwable
    {
        PaxosRow lwt = firstRecentRow(r -> r.cfId.equals(DseFixtures.PAXOS_LWT_TABLE_ID));
        PaxosRow emptyRound = firstRecentRow(r -> r.proposalBallot != null);
        for (PaxosRow row : new PaxosRow[]{ lwt, emptyRound })
        {
            savePaxosRow(row, DseFixtures.PAXOS_UNKNOWN_DSE_VERSION);
            TableMetadata metadata = Schema.instance.getTableMetadata(TableId.fromUUID(row.cfId));
            try
            {
                SystemKeyspace.loadPaxosState(decorate(row), metadata, FBUtilities.nowInSeconds());
                fail("decoded a Paxos row of messaging version " + DseFixtures.PAXOS_UNKNOWN_DSE_VERSION);
            }
            catch (IllegalStateException e)
            {
                // the proposal is decoded first, when there is one
                String column = row.proposalBallot == null ? "most_recent_commit" : "proposal";
                assertEquals("Cannot decode system.paxos." + column + " of table " + row.cfId + ", row_key 0x" +
                             ByteBufferUtil.bytesToHex(row.rowKey) + ": it was stored with messaging version " +
                             DseFixtures.PAXOS_UNKNOWN_DSE_VERSION + ", which is not a " +
                             "DSE 6 version (256, 512, 768, 1024, 1280 or 1536). Lightweight transactions and Paxos repair of that " +
                             "partition fail until the row expires, with the TTL DSE gave it from the table's gc_grace_seconds, or " +
                             "a superuser deletes it from system.paxos on each replica",
                             e.getMessage());
            }
        }
        // a proposal of an unknown version counts as in progress, so that it is repaired, and refused there
        DecoratedKey key = decorate(emptyRound);
        PaxosKeyState keyState = PaxosRows.getCommitState(key, paxosRow(key, emptyRound.cfId), null);
        assertNotNull(keyState);
        assertFalse(keyState.committed);
        assertEquals(Ballot.fromUuid(emptyRound.proposalBallot), keyState.ballot);

        // the remedy of the error text, on rows already flushed as DSE left them: an operator deletes each row above the
        // timestamps of its cells; the deleted row has no state to track (the flush of system.paxos that used to fail on it
        // is covered by DsePaxosStateTest: this test does not start the uncommitted tracker), and lightweight transactions
        // work again
        ColumnFamilyStore paxos = Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME).getColumnFamilyStore(SystemKeyspace.PAXOS);
        paxos.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        for (PaxosRow row : new PaxosRow[]{ lwt, emptyRound })
        {
            DseFixtures.Statement deletion = DseFixtures.paxosRowDeletion(row, writetimes(row));
            executeNet(deletion.cql, deletion.values);
        }
        paxos.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        assertNull(PaxosRows.getCommitState(key, paxosRow(key, emptyRound.cfId), null));
        PaxosState.unsafeReset();
        execute("INSERT INTO lab.lwt (id, v) VALUES (?, 2)", lwt.key());
        assertTrue(executeNet("UPDATE lab.lwt SET v = 3 WHERE id = ? IF v = 2", lwt.key()).wasApplied());
        assertEquals(3, serial("SELECT v FROM lab.lwt WHERE id = " + lwt.key()).one().getInt("v"));
        assertTrue(serial("SELECT * FROM bbtest.t WHERE id = " + emptyRound.key()).isExhausted());
    }

    @Test
    public void lwtOnDsePaxosStatePaxosV1InNone() throws Throwable
    {
        lwtOnDsePaxosState(InternodeCompatibilityMode.NONE, Config.PaxosVariant.v1);
    }

    @Test
    public void lwtOnDsePaxosStatePaxosV1InDse6() throws Throwable
    {
        lwtOnDsePaxosState(InternodeCompatibilityMode.DSE_6, Config.PaxosVariant.v1);
    }

    @Test
    public void lwtOnDsePaxosStatePaxosV2InNone() throws Throwable
    {
        lwtOnDsePaxosState(InternodeCompatibilityMode.NONE, Config.PaxosVariant.v2);
    }

    private void lwtOnDsePaxosState(InternodeCompatibilityMode mode, Config.PaxosVariant variant) throws Throwable
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(mode);
        DatabaseDescriptor.setPaxosVariant(variant);
        PaxosRow lwt = firstRecentRow(r -> r.cfId.equals(DseFixtures.PAXOS_LWT_TABLE_ID));
        PaxosRow emptyRound = firstRecentRow(r -> r.proposalBallot != null);
        savePaxosRow(lwt, DseCompat.DSE_681_VERSION);
        savePaxosRow(emptyRound, DseCompat.DSE_681_VERSION);
        execute("INSERT INTO lab.lwt (id, v) VALUES (?, 2)", lwt.key());

        assertEquals(2, serial("SELECT v FROM lab.lwt WHERE id = " + lwt.key()).one().getInt("v"));
        assertTrue(executeNet("UPDATE lab.lwt SET v = 3 WHERE id = ? IF v = 2", lwt.key()).wasApplied());
        assertEquals(3, serial("SELECT v FROM lab.lwt WHERE id = " + lwt.key()).one().getInt("v"));
        assertTrue(serial("SELECT * FROM bbtest.t WHERE id = " + emptyRound.key()).isExhausted());
        assertTrue(executeNet("INSERT INTO bbtest.t (id, ck, v) VALUES (?, 'u1', 'x') IF NOT EXISTS", emptyRound.key()).wasApplied());

        // what this software wrote back carries its own version, never DSE's: the commit, and the empty proposal a serial
        // read leaves after it (CASSANDRA-12126) where there is one
        int ownVersion = StorageCompatibilityMode.current().storageMessagingVersion();
        for (PaxosRow row : new PaxosRow[]{ lwt, emptyRound })
        {
            UntypedResultSet.Row stored = execute("SELECT proposal, proposal_version, most_recent_commit_version FROM system.paxos " +
                                                  "WHERE row_key = ? AND cf_id = ?", row.rowKey, row.cfId).one();
            assertEquals(ownVersion, stored.getInt("most_recent_commit_version"));
            assertEquals(stored.has("proposal"), stored.has("proposal_version"));
            if (stored.has("proposal_version"))
                assertEquals(ownVersion, stored.getInt("proposal_version"));
        }
    }

    @Test
    public void inProgressDseProposalPaxosV1InNone() throws Throwable
    {
        inProgressDseProposal(InternodeCompatibilityMode.NONE, Config.PaxosVariant.v1);
    }

    @Test
    public void inProgressDseProposalPaxosV1InDse6() throws Throwable
    {
        inProgressDseProposal(InternodeCompatibilityMode.DSE_6, Config.PaxosVariant.v1);
    }

    @Test
    public void inProgressDseProposalPaxosV2InNone() throws Throwable
    {
        inProgressDseProposal(InternodeCompatibilityMode.NONE, Config.PaxosVariant.v2);
    }

    /**
     * A DSE proposal accepted but never committed (DSE nulls the proposal at commit, so the fixture has none; this one is
     * a committed update of the fixture saved as a proposal): it is in progress for the uncommitted tracker, and a serial
     * read completes the round with DSE's update.
     */
    private void inProgressDseProposal(InternodeCompatibilityMode mode, Config.PaxosVariant variant) throws Throwable
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(mode);
        DatabaseDescriptor.setPaxosVariant(variant);
        PaxosRow committed = firstRecentRow(r -> r.cfId.equals(DseFixtures.PAXOS_COLLECTION_TABLE_ID) && !isEmptyUpdate(r.mostRecentCommit, r.key()));
        DseFixtures.Statement proposal = committed.saveCommitAsAcceptedProposal(DseCompat.DSE_681_VERSION);
        QueryProcessor.executeInternal(proposal.cql, proposal.values);
        DecoratedKey key = decorate(committed);

        PaxosKeyState keyState = PaxosRows.getCommitState(key, paxosRow(key, committed.cfId), null);
        assertNotNull(keyState);
        assertFalse(keyState.committed);
        assertEquals(Ballot.fromUuid(committed.mostRecentCommitAt), keyState.ballot);
        // what Paxos repair is given to complete
        List<DecoratedKey> uncommitted = new ArrayList<>();
        try (CloseableIterator<UncommittedPaxosKey> keys = PaxosState.uncommittedTracker().uncommittedKeyIterator(TableId.fromUUID(committed.cfId), null))
        {
            keys.forEachRemaining(k -> uncommitted.add(k.getKey()));
        }
        assertEquals(Collections.singletonList(key), uncommitted);
        PaxosState.Snapshot state = SystemKeyspace.loadPaxosState(key, Schema.instance.getTableMetadata(TableId.fromUUID(committed.cfId)),
                                                                  FBUtilities.nowInSeconds());
        assertNotNull(state.accepted);
        assertEquals(values(committed), committedValues(state.accepted.update));

        List<String> read = new ArrayList<>();
        for (com.datastax.driver.core.Row row : serial("SELECT ck, v FROM bbtest.t WHERE id = " + committed.key()))
            read.add(row.getString("ck") + '=' + row.getString("v"));
        assertEquals(values(committed), read);
        assertEquals(values(committed).size(), execute("SELECT * FROM bbtest.t WHERE id = ?", committed.key()).size());
    }

    /** The write timestamps of the cells of a row of system.paxos, as the remedy reads them first. */
    private long[] writetimes(PaxosRow row) throws Throwable
    {
        UntypedResultSet.Row stored = execute("SELECT writetime(in_progress_ballot) AS a, writetime(in_progress_read_ballot) AS b, " +
                                              "writetime(proposal_ballot) AS c, writetime(proposal_version) AS d, " +
                                              "writetime(most_recent_commit_at) AS e " +
                                              "FROM system.paxos WHERE row_key = ? AND cf_id = ?", row.rowKey, row.cfId).one();
        long[] writetimes = new long[5];
        int i = 0;
        for (String column : new String[]{ "a", "b", "c", "d", "e" })
            writetimes[i++] = stored.has(column) ? stored.getLong(column) : Long.MIN_VALUE;
        return writetimes;
    }

    private ResultSet serial(String query)
    {
        return executeNet(new SimpleStatement(query).setConsistencyLevel(ConsistencyLevel.SERIAL));
    }

    private static PaxosRow firstRow(Predicate<PaxosRow> filter) throws Exception
    {
        return DseFixtures.paxosRows().stream().filter(filter).findFirst().orElseThrow(AssertionError::new);
    }

    /** The same row with its ballots an hour old, for the Paxos of this software, which purges older state. */
    private static PaxosRow firstRecentRow(Predicate<PaxosRow> filter) throws Exception
    {
        return DseFixtures.paxosRowsOfAnHourAgo().stream().filter(filter).findFirst().orElseThrow(AssertionError::new);
    }

    private static DecoratedKey decorate(PaxosRow row)
    {
        return Schema.instance.getTableMetadata(TableId.fromUUID(row.cfId)).partitioner.decorateKey(row.rowKey);
    }

    /**
     * The rows a fixture commit wrote, as {@code <ck>=<v>}: {@code =2} for lab.lwt's {@code UPDATE … SET v = 2} (no
     * clustering), the rows u1 and u3 of a conditional batch of bbtest.t with {@code v = 'cas-<coordinator>'}.
     */
    private static List<String> values(PaxosRow row)
    {
        List<String> values = new ArrayList<>();
        if (row.cfId.equals(DseFixtures.PAXOS_LWT_TABLE_ID))
        {
            values.add("=2");
        }
        else
        {
            values.add("u1=" + row.casBatchValue());
            values.add("u3=" + row.casBatchValue());
        }
        return values;
    }

    private static List<String> committedValues(PartitionUpdate update) throws Exception
    {
        List<String> values = new ArrayList<>();
        TableMetadata metadata = update.metadata();
        boolean lwt = metadata.id.asUUID().equals(DseFixtures.PAXOS_LWT_TABLE_ID);
        try (UnfilteredRowIterator partition = update.unfilteredIterator())
        {
            while (partition.hasNext())
            {
                Row row = (Row) partition.next();
                ByteBuffer v = row.getCell(metadata.getColumn(ByteBufferUtil.bytes("v"))).buffer();
                values.add(lwt ? "=" + ByteBufferUtil.toInt(v)
                               : ByteBufferUtil.string(row.clustering().bufferAt(0)) + '=' + ByteBufferUtil.string(v));
            }
        }
        return values;
    }

    /** Writes a fixture row as DSE wrote it, see {@link PaxosRow#saveStatements(int)}. */
    private static void savePaxosRow(PaxosRow row, int storedVersion)
    {
        for (DseFixtures.Statement statement : row.saveStatements(storedVersion))
            QueryProcessor.executeInternal(statement.cql, statement.values);
    }

    private static Row paxosRow(DecoratedKey key, UUID cfId)
    {
        TableMetadata paxos = Schema.instance.getTableMetadata(SchemaConstants.SYSTEM_KEYSPACE_NAME, SystemKeyspace.PAXOS);
        DecoratedKey paxosKey = paxos.partitioner.decorateKey(key.getKey());
        SinglePartitionReadCommand command = SinglePartitionReadCommand.create(paxos, FBUtilities.nowInSeconds(), paxosKey,
                                                                               new BufferClustering(UUIDType.instance.decompose(cfId)));
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator partitions = command.executeLocally(controller);
             UnfilteredRowIterator partition = Iterators.getOnlyElement(partitions))
        {
            return (Row) Iterators.getOnlyElement(partition);
        }
    }

    /** Whether DSE's serialization of an update (table id, maximum timestamp, key, flags) has the IS_EMPTY flag. */
    private static boolean isEmptyUpdate(ByteBuffer dseUpdate, int key)
    {
        ByteBuffer b = dseUpdate.duplicate();
        b.position(b.position() + 16 + 8);
        assertEquals(4, b.get());
        assertEquals(key, b.getInt());
        return (b.get() & 0x01) != 0;
    }
}
