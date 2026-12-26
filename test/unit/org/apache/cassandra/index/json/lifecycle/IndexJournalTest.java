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
import java.nio.channels.FileChannel;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.journal.Checkpoint;
import org.apache.cassandra.index.json.journal.Generation;
import org.apache.cassandra.index.json.journal.IndexDefinition;
import org.apache.cassandra.index.json.journal.Journal;
import org.apache.cassandra.index.json.journal.JournalEntry;
import org.apache.cassandra.index.json.journal.JournalFileReader;
import org.apache.cassandra.index.json.journal.JournalState;
import org.apache.cassandra.index.json.journal.KnownSSTable;
import org.apache.cassandra.index.json.journal.NodeJournals;
import org.apache.cassandra.index.json.journal.PendingEntry;
import org.apache.cassandra.index.json.journal.SSTableIdentity;
import org.apache.cassandra.index.json.journal.Shard;
import org.apache.cassandra.index.json.journal.Target;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Hex;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What the journal says of an index that was just created.
 */
public class IndexJournalTest extends CQLTester
{
    private StorageCompatibilityMode mode;
    private boolean allowCreate;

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

    private JsonIndex createJsonIndex() throws Exception
    {
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
        JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        return index;
    }

    private void insertAndFlush(int key)
    {
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", key, "{\"a\":" + key + '}');
        flush();
    }

    @Test
    public void testNewIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        disableCompaction();
        insertAndFlush(1);
        insertAndFlush(2);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        JsonIndex index = createJsonIndex();
        LiveShards shards = index.lifecycle().shards();
        // the first checkpoint of each file says it, whatever the build of the rows has recorded since
        List<Path> files = files(shards.indexDirectories().get(0).resolve("journal"));
        assertThat(files).hasSize(2);
        Checkpoint state = read(files.get(0));
        assertThat(read(files.get(1))).isEqualTo(state);

        IndexMetadata metadata = index.getIndexMetadata();
        String nonce = index.lifecycle().view().nonce();
        assertThat(state.generations()).hasSize(1);
        Generation generation = state.generations().get(0);
        assertThat(generation.id()).isEqualTo(IndexJournal.FIRST_GENERATION);
        assertThat(generation.state()).isEqualTo(Generation.State.BUILDING);
        assertThat(generation.documentIndex()).isEqualTo(new IndexDefinition("docs", nonce, metadata.options));

        assertThat(state.shards()).hasSize(shards.shards().size());
        for (int i = 0; i < state.shards().size(); i++)
        {
            Shard recorded = state.shards().get(i);
            IndexShard open = shards.shards().get(i);
            assertThat(recorded.id()).isEqualTo(open.lastCommit().shard());
            assertThat(recorded.generation()).isEqualTo(generation.id());
            assertThat(recorded.slice()).isEqualTo(open.lastCommit().slice());
            assertThat(recorded.splitFactor()).isEqualTo(open.lastCommit().splitFactor());
            assertThat(recorded.state().known()).isEqualTo(Shard.State.SERVING);
            assertThat(open.lastCommit().generation()).isEqualTo(generation.id());
            assertThat(open.lastCommit().bootCounter()).isEqualTo(IndexJournal.FIRST_BOOT);
            assertThat(shards.indexDirectories().get(0).startsWith(recorded.dataDirectory())).isTrue();
        }

        List<KnownSSTable> known = new ArrayList<>();
        for (SSTableReader sstable : table.getLiveSSTables())
            known.add(SSTableIdentity.of(sstable));
        assertThat(state.known()).hasSize(2).containsExactlyInAnyOrderElementsOf(known);

        Token minimum = Murmur3Partitioner.instance.getMinimumToken();
        assertThat(state.pending()).hasSize(1);
        PendingEntry entry = state.pending().get(0).entry();
        assertThat(entry.target()).isEqualTo(Target.generation(generation.id()));
        assertThat(entry.ranges()).containsExactly(new Range<>(minimum, minimum));
        assertThat(entry.source()).isNull();
        assertThat(entry.mode().known()).isEqualTo(PendingEntry.Mode.PLAIN);
        assertThat(entry.cause().known()).isEqualTo(PendingEntry.Cause.FIRST_BUILD);
        assertThat(entry.report().known()).isEqualTo(PendingEntry.Report.NOT_INDEXED);
    }

    static List<Path> files(Path directory) throws IOException
    {
        List<Path> files = new ArrayList<>();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(directory, "*.log"))
        {
            for (Path file : stream)
                files.add(file);
        }
        return files;
    }

    /** @return the checkpoint of a file, which may be written meanwhile */
    static Checkpoint read(Path file) throws IOException
    {
        List<JournalEntry> entries = new ArrayList<>();
        JournalFileReader.Result result;
        try (FileChannel channel = FileChannel.open(file))
        {
            result = JournalFileReader.read(channel, Murmur3Partitioner.instance, entries::add);
        }
        assertThat(result.status()).isIn(JournalFileReader.Status.COMPLETE, JournalFileReader.Status.TORN_TAIL);
        assertThat(result.isCheckpointDamaged()).isFalse();
        assertThat(result.header().bootCounter()).isEqualTo(IndexJournal.FIRST_BOOT);
        Checkpoint.Assembler assembler = new Checkpoint.Assembler();
        for (JournalEntry entry : entries)
            assembler.add(entry.record());
        return assembler.checkpoint();
    }

    /**
     * The index of an empty table is queryable once its creation has ended, without a build, whatever the journal says
     * of its generation.
     */
    @Test
    public void testEmptyTableIsQueryableAtOnce() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        LiveShards shards = createJsonIndex().lifecycle().shards();
        assertThat(IndexStatusManager.instance.getIndexStatus(FBUtilities.getBroadcastAddressAndPort(), KEYSPACE,
                                                              "docs"))
        .isEqualTo(Index.Status.BUILD_SUCCEEDED);
        Checkpoint state = shards.journal().journal().read(JournalState::checkpoint);
        assertThat(state.generations().get(0).state()).isEqualTo(Generation.State.BUILDING);
        assertThat(execute("SELECT k FROM %s WHERE expr(docs, '{\"filter\": {\"a\": 1}}')").size()).isZero();
    }

    /**
     * A commit carries the last sequence that was durable when it began.
     */
    @Test
    public void testCommitCarriesTheDurableSequence() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        LiveShards shards = createJsonIndex().lifecycle().shards();
        // the opening records that the table has no row
        assertThat(shards.journal().journal().sync(TimeUnit.MINUTES.toNanos(1))).isTrue();
        long durable = shards.journal().durableSequence();
        assertThat(durable).isPositive();
        insertAndFlush(1);
        long highest = 0;
        for (IndexShard shard : shards.shards())
            highest = Math.max(highest, shard.lastCommit().journalSequence());
        assertThat(highest).isEqualTo(durable);
    }

    @Test
    public void testDropOfTheIndexClosesTheJournal() throws Throwable
    {
        testClose(index -> dropIndex("DROP INDEX %s.docs"), true);
    }

    @Test
    public void testDropOfTheTableClosesTheJournal() throws Throwable
    {
        testClose(index -> dropTable("DROP TABLE %s"), true);
    }

    @Test
    public void testUnloadClosesTheJournal() throws Throwable
    {
        testClose(index -> index.lifecycle().getUnloadTask().call(), false);
    }

    private interface Close
    {
        void run(JsonIndex index) throws Exception;
    }

    private void testClose(Close close, boolean isDeleted) throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        JsonIndex index = createJsonIndex();
        LiveShards shards = index.lifecycle().shards();
        Journal journal = shards.journal().journal();
        Path directory = shards.indexDirectories().get(0);
        assertThat(NodeJournals.disks().journals()).contains(journal);
        close.run(index);
        index.lifecycle().closing().get(1, TimeUnit.MINUTES);
        assertThat(NodeJournals.disks().journals()).doesNotContain(journal);
        assertThat(journal.awaitClosed(0)).as("The files of the journal are closed").isTrue();
        assertThat(Files.exists(directory)).isEqualTo(!isDeleted);
    }

    @Test
    public void testIdentityWithAndWithoutADigest() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        insertAndFlush(1);
        SSTableReader sstable = getCurrentColumnFamilyStore().getLiveSSTables().iterator().next();
        KnownSSTable known = SSTableIdentity.of(sstable);
        Path digest = sstable.descriptor.fileFor(SSTableFormat.Components.DIGEST).toPath();
        assertThat(known.id()).isEqualTo(sstable.descriptor.id);
        assertThat(known.dataLength()).isEqualTo(Files.size(sstable.descriptor.fileFor(SSTableFormat.Components.DATA)
                                                                              .toPath()));
        assertThat(known.checkKind().known()).isEqualTo(KnownSSTable.CheckKind.DIGEST_CRC32);
        assertThat(known.check()).isEqualTo(Hex.bytesToHex(Files.readAllBytes(digest)));

        Files.delete(digest);
        KnownSSTable without = SSTableIdentity.of(sstable);
        assertThat(without.checkKind().known()).isEqualTo(KnownSSTable.CheckKind.STATISTICS);
        assertThat(without.check()).isEqualTo(KnownSSTable.statisticsCheck(sstable.getFirst().getKey(),
                                                                           sstable.getLast().getKey(),
                                                                           sstable.getMinTimestamp(),
                                                                           sstable.getMaxTimestamp(),
                                                                           sstable.getTotalRows()));
    }
}
