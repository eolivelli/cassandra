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

package org.apache.cassandra.index.json.lifecycle;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.awaitility.Awaitility;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.builds.BuildRecords;
import org.apache.cassandra.index.json.builds.TableBuilds;
import org.apache.cassandra.index.json.engine.QueryDescription;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultPointRule;
import org.apache.cassandra.index.json.fault.FaultPoints;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.index.json.journal.JournalHeader;
import org.apache.cassandra.index.json.journal.PendingEntry;
import org.apache.cassandra.index.json.journal.StoredJournal;
import org.apache.cassandra.index.json.journal.Target;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What the journal of an index records of its builds: what a commit of the shards holds is no longer pending, and
 * nothing else.
 */
@RunWith(BMUnitRunner.class)
@BMRules(rules = { @BMRule(name = "a commit of a shard",
                           targetClass = "org.apache.cassandra.index.json.shard.IndexShard",
                           targetMethod = "commit",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    BuildRecordsTest.COMMIT + "\")"),
                   @BMRule(name = "the record of a drop",
                           targetClass = "org.apache.cassandra.index.json.lifecycle.SSTableRecords",
                           targetMethod = "recordDropped",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    BuildRecordsTest.DROP + "\")") })
public class BuildRecordsTest extends CQLTester
{
    static final String COMMIT = "commit of a shard";
    static final String DROP = "record of a drop";

    @Rule
    public FaultRule faults = new FaultRule();

    private StorageCompatibilityMode mode;
    private boolean allowCreate;
    private String index;

    @Before
    public void allowCreate()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        allowCreate = DatabaseDescriptor.getRawConfig().json_index.allow_create;
        DatabaseDescriptor.getRawConfig().json_index.allow_create = true;
    }

    @After
    public void restore()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        DatabaseDescriptor.getRawConfig().json_index.allow_create = allowCreate;
    }

    private void createDocuments()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        getCurrentColumnFamilyStore().disableAutoCompaction();
    }

    private void insert(int from, int to) throws Throwable
    {
        for (int key = from; key < to; key++)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", key, "{\"a\":" + key + '}');
    }

    private LiveShards createIndex() throws Exception
    {
        index = "docs_" + currentTable();
        createIndexAsync("CREATE CUSTOM INDEX " + index + " ON %s (doc) USING 'JsonIndex'");
        JsonIndex created = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(index);
        created.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        return created.lifecycle().shards();
    }

    private Index.Status status()
    {
        return IndexStatusManager.instance.getIndexStatus(FBUtilities.getBroadcastAddressAndPort(), KEYSPACE, index);
    }

    private void awaitBuilt()
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> status() == Index.Status.BUILD_SUCCEEDED);
    }

    /** @return what the next start of the node would find pending */
    private List<PendingEntry> stored(LiveShards shards)
    {
        assertThat(shards.journal().journal().sync(TimeUnit.MINUTES.toNanos(1))).isTrue();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        JsonIndex created = (JsonIndex) table.indexManager.getIndexByName(index);
        StoredJournal stored =
            StoredJournal.read(table.metadata().id, shards.nonce(),
                               JournalHeader.definitionHash(created.getIndexMetadata().options),
                               List.of(shards.indexDirectories().get(0).resolve("journal")), table.getPartitioner());
        assertThat(stored.status()).as(stored.message()).isEqualTo(StoredJournal.Status.FOUND);
        return stored.state().pendingOf(Target.generation(IndexJournal.FIRST_GENERATION));
    }

    private static Range<Token> ring(ColumnFamilyStore table)
    {
        Token minimum = table.getPartitioner().getMinimumToken();
        return new Range<>(minimum, minimum);
    }

    @Test
    public void testEmptyTable() throws Throwable
    {
        createDocuments();
        LiveShards shards = createIndex();
        assertThat(shards.pending()).isEmpty();
        assertThat(stored(shards)).isEmpty();
        insert(0, 10);
        flush();
        assertThat(stored(shards)).isEmpty();
    }

    /** Until a commit holds the rows, a crash would lose them from the shards: the journal says that they lack. */
    @Test
    public void testRowsAreBuiltOnceTheyAreCommitted() throws Throwable
    {
        createDocuments();
        insert(0, 100);
        // else the creation of the index does it, and leaves a gap when the shards open meanwhile
        flush();
        LiveShards shards;
        try (Fault commit = FaultPoints.stop(COMMIT))
        {
            shards = createIndex();
            commit.awaitHit();
            assertThat(status()).isEqualTo(Index.Status.FULL_REBUILD_STARTED);
            ranges(shards.pending(), ring(getCurrentColumnFamilyStore()));
            ranges(stored(shards), ring(getCurrentColumnFamilyStore()));
        }
        awaitBuilt();
        for (ShardQueue queue : shards.queues().queues())
            assertThat(queue.committedChanges()).isEqualTo(queue.appliedChanges());
        assertThat(shards.pending()).isEmpty();
        assertThat(stored(shards)).isEmpty();
    }

    /** Range entries of what the first build lacks, which cover the range together. */
    private static void ranges(List<PendingEntry> entries, Range<Token> range)
    {
        assertThat(entries).hasSize(1);
        assertThat(entries.get(0).source()).isNull();
        assertThat(entries.get(0).ranges()).containsExactly(range);
    }

    @Test
    public void testFailedCommitLeavesItsSlicePending() throws Throwable
    {
        createDocuments();
        insert(0, 100);
        // else the creation of the index does it, and leaves a gap when the shards open meanwhile
        flush();
        LiveShards shards;
        try (Fault commit = FaultPoints.fail(COMMIT, () -> new IOException("Input/output error")))
        {
            shards = createIndex();
            commit.awaitHit();
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> status() == Index.Status.BUILD_FAILED);
        }
        assertThat(stored(shards)).hasSize(1);
        List<Range<Token>> pending = new ArrayList<>(stored(shards).get(0).ranges());
        for (ShardQueue queue : shards.queues().queues())
        {
            if (queue.hasFailed())
                assertThat(pending).anyMatch(range -> range.contains(queue.slice()));
        }
    }

    /** The sstables received are pending and referenced until a commit holds their rows. */
    @Test
    public void testReceivedSSTables() throws Throwable
    {
        createDocuments();
        insert(0, 100);
        flush();
        SSTableReader sstable = getCurrentColumnFamilyStore().getLiveSSTables().iterator().next();
        LiveShards shards = createIndex();
        awaitBuilt();
        SSTableRecords records = shards.sstableRecords();
        receive(records, sstable);
        assertThat(records.referenced()).containsExactly(sstable.descriptor.id);
        try (Fault commit = FaultPoints.stop(COMMIT))
        {
            // the rows are in the shards already: this makes them commit
            insert(100, 200);
            shards.builds().buildSSTables(List.of(sstable), TableBuilds.Coverage.AWAITED);
            commit.awaitHit();
            assertThat(stored(shards)).hasSize(1);
        }
        // the build was not asked for through the index, which goes on reporting itself built
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> shards.builds().isDone());
        assertThat(stored(shards)).isEmpty();
        assertThat(records.referenced()).isEmpty();
    }

    private static void receive(SSTableRecords records, SSTableReader sstable)
    {
        TimeUUID transaction = TimeUUID.Generator.nextTimeUUID();
        records.committing(transaction, OperationType.STREAM, StreamOperation.BOOTSTRAP, List.of(), List.of(sstable));
        records.added(List.of(sstable), false);
    }

    /** A build of the whole table reads also the sstables received that a compaction has replaced. */
    @Test
    public void testWholeBuildReadsACompactedSSTable() throws Throwable
    {
        createDocuments();
        insert(0, 100);
        flush();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        SSTableReader sstable = table.getLiveSSTables().iterator().next();
        LiveShards shards = createIndex();
        awaitBuilt();
        SSTableRecords records = shards.sstableRecords();
        receive(records, sstable);
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        table.forceMajorCompaction();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        assertThat(table.getLiveSSTables()).doesNotContain(sstable);
        assertThat(records.pending()).extracting(PendingEntry::source).containsExactly(sstable.descriptor.id);

        shards.builds().rebuild(false, () -> {}).get(1, TimeUnit.MINUTES);
        assertThat(records.pending()).isEmpty();
        assertThat(records.referenced()).isEmpty();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> sstable.selfRef().globalCount() == 0);
    }

    /** A build does not see what the table gets after its start, and does not remove what the ranges to check hold. */
    @Test
    public void testWhatABuildLeavesPending() throws Throwable
    {
        createDocuments();
        insert(0, 100);
        flush();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        SSTableReader sstable = table.getLiveSSTables().iterator().next();
        LiveShards shards = createIndex();
        awaitBuilt();
        SSTableRecords records = shards.sstableRecords();
        BuildRecords.Begin before = records.begin();
        receive(records, sstable);
        records.built(ring(table), true, Set.of(sstable.descriptor.id), before);
        assertThat(records.pending()).hasSize(1);
        // one that did not read it
        records.built(ring(table), true, Set.of(), records.begin());
        assertThat(records.pending()).hasSize(1);
        records.built(ring(table), false, Set.of(sstable.descriptor.id), records.begin());
        assertThat(records.pending()).isEmpty();

        TimeUUID drop = TimeUUID.Generator.nextTimeUUID();
        records.committing(drop, OperationType.REMOVE_UNREADEABLE, null, List.of(sstable), List.of());
        records.aborted(drop);
        shards.builds().rebuild(false, () -> {}).get(1, TimeUnit.MINUTES);
        records.tableIsEmpty(records.look());
        assertThat(records.pending()).hasSize(1);
        assertThat(records.pending().get(0).mode().is(PendingEntry.Mode.CHECKED)).isTrue();

        // unlike a rebuild that the user asks for, which first empties the shards
        rebuildFromEmptyShards(shards);
    }

    /** @return the documents of the shards, those of rows that the table lacks included */
    private static long documents(LiveShards shards) throws IOException
    {
        long documents = 0;
        for (IndexShard shard : shards.shards())
        {
            shard.engine().refresh();
            try (ShardReader reader = shard.engine().acquireReader())
            {
                documents += reader.count(QueryDescription.everyDocument(), TokenIntervals.ALL, () -> false);
            }
        }
        return documents;
    }

    private void rebuildFromEmptyShards(LiveShards shards) throws Throwable
    {
        assertThat(shards.needsEmptyShards()).isTrue();
        long rows = execute("SELECT k FROM %s").size();
        JsonIndex rebuilt = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(index);
        CompletableFuture<? extends Future<?>> rebuild;
        try (Fault commit = FaultPoints.stop(COMMIT))
        {
            // the emptied shards are committed first
            rebuild = CompletableFuture.supplyAsync(rebuilt::rebuild);
            commit.awaitHit();
            assertThat(status()).isNotEqualTo(Index.Status.BUILD_SUCCEEDED);
        }
        rebuild.get(1, TimeUnit.MINUTES).get(1, TimeUnit.MINUTES);
        awaitBuilt();
        assertThat(shards.needsEmptyShards()).isFalse();
        // the new files say that the drops have ended
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> stored(shards).isEmpty());
        assertThat(documents(shards)).isEqualTo(rows);
    }

    /** What went on without its record may be missed by the index and by the journal: no query is answered. */
    @Test
    public void testChangeWithoutARecord() throws Throwable
    {
        createDocuments();
        insert(0, 100);
        flush();
        SSTableReader sstable = getCurrentColumnFamilyStore().getLiveSSTables().iterator().next();
        LiveShards shards = createIndex();
        awaitBuilt();
        assertThat(shards.unrecordedChange()).isNull();
        try (Fault drop = FaultPoints.fail(DROP, () -> new IllegalStateException("test")))
        {
            shards.sstableRecords().committing(TimeUUID.Generator.nextTimeUUID(), OperationType.REMOVE_UNREADEABLE,
                                               null, List.of(sstable), List.of());
            drop.awaitHit();
        }
        assertThat(shards.unrecordedChange()).isNotNull();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> status() != Index.Status.BUILD_SUCCEEDED);
        rebuildFromEmptyShards(shards);
        assertThat(shards.unrecordedChange()).isNull();
    }

    /** An addition that is not recorded before the table has its sstables is recorded then. */
    @Test
    public void testAdditionWithoutARecord() throws Throwable
    {
        createDocuments();
        insert(0, 100);
        flush();
        SSTableReader sstable = getCurrentColumnFamilyStore().getLiveSSTables().iterator().next();
        LiveShards shards = createIndex();
        awaitBuilt();
        SSTableRecords records = shards.sstableRecords();
        // fails before the record
        records.committing(TimeUUID.Generator.nextTimeUUID(), OperationType.STREAM, StreamOperation.BOOTSTRAP,
                           List.of(), Collections.singletonList(null));
        assertThat(shards.unrecordedChange()).isNull();
        assertThat(records.pending()).isEmpty();
        records.added(List.of(sstable), false);
        assertThat(shards.unrecordedChange()).isNull();
        assertThat(status()).isEqualTo(Index.Status.BUILD_SUCCEEDED);
    }
}
