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
import java.io.RandomAccessFile;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.awaitility.Awaitility;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.builds.UnbuiltRanges;
import org.apache.cassandra.index.json.document.Fields;
import org.apache.cassandra.index.json.engine.QueryDescription;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.journal.JournalFiles;
import org.apache.cassandra.index.json.journal.PendingEntry;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.io.sstable.IScrubber;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.PathUtils;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What a start of the node opens of the shards that the last one left, and what it builds. The rows are in sstables:
 * nothing replays the commit log here.
 */
public class StartupShardsTest extends CQLTester
{
    private static final int ROWS = 200;
    private static final int LARGE_ROWS = 100;

    private StorageCompatibilityMode mode;
    private boolean allowCreate;
    private JsonIndex index;
    /** Those opened by the last call of {@link #start}. */
    private LiveShards opened;

    @Before
    public void createTableOfRows() throws Throwable
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        allowCreate = DatabaseDescriptor.getRawConfig().json_index.allow_create;
        DatabaseDescriptor.getRawConfig().json_index.allow_create = true;
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        getCurrentColumnFamilyStore().disableAutoCompaction();
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
        index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        insert(0, ROWS);
        flush();
    }

    @After
    public void restore()
    {
        if (opened != null)
            opened.close(1, TimeUnit.MINUTES, true);
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        DatabaseDescriptor.getRawConfig().json_index.allow_create = allowCreate;
    }

    private void insert(int from, int to) throws Throwable
    {
        for (int key = from; key < to; key++)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", key, "{\"a\":" + key + '}');
    }

    /** Closes the shards of the index, as the stop of the node does. */
    private LiveShards stop() throws IOException
    {
        LiveShards shards = index.lifecycle().shards();
        index.lifecycle().closeShards(false);
        return shards;
    }

    /** Opens the shards as the next start of the node does; the builds wait for {@link #build}. */
    private LiveShards start() throws IOException
    {
        opened = LiveShards.open(getCurrentColumnFamilyStore(), index.lifecycle().view(), index.writes(), true,
                                 reason -> {}, () -> {}, () -> {}, () -> {});
        if (opened.isResumed())
            opened.buildPending(getCurrentColumnFamilyStore());
        return opened;
    }

    private void build()
    {
        opened.startBuilds();
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> opened.builds().isDone() && opened.pending().isEmpty());
    }

    /** @return the documents of the shards, those of rows that the table lacks included */
    private long documents() throws IOException
    {
        return documents(QueryDescription.everyDocument());
    }

    private long documents(QueryDescription query) throws IOException
    {
        long documents = 0;
        for (IndexShard shard : opened.shards())
        {
            shard.engine().refresh();
            try (ShardReader reader = shard.engine().acquireReader())
            {
                documents += reader.count(query, TokenIntervals.ALL, () -> false);
            }
        }
        return documents;
    }

    private SSTableReader sstable()
    {
        Set<SSTableReader> live = getCurrentColumnFamilyStore().getLiveSSTables();
        assertThat(live).hasSize(1);
        return live.iterator().next();
    }

    private static Set<Path> directoriesOf(LiveShards shards) throws IOException
    {
        Set<Path> directories = new HashSet<>();
        for (Path index : shards.indexDirectories())
        {
            Path generation = index.resolve(Long.toString(IndexJournal.FIRST_GENERATION));
            if (!Files.exists(generation))
                continue;
            try (Stream<Path> children = Files.list(generation))
            {
                directories.addAll(children.collect(Collectors.toSet()));
            }
        }
        return directories;
    }

    /** @return the shards with a token of the sstable */
    private static long shardsOf(LiveShards shards, SSTableReader sstable)
    {
        return shards.shards().stream()
                     .filter(shard -> shard.lastCommit().slice().intersects(sstable.getBounds()))
                     .count();
    }

    @Test
    public void testNothingIsBuiltAgain() throws Throwable
    {
        LiveShards before = stop();
        for (int boot = 2; boot < 5; boot++)
        {
            start();
            assertThat(opened.isResumed()).isTrue();
            assertThat(opened.journal().bootCounter()).isEqualTo(boot);
            assertThat(opened.shards()).hasSize(before.shards().size());
            assertThat(opened.pending()).isEmpty();
            assertThat(opened.builds().isDone()).isTrue();
            assertThat(documents()).isEqualTo(ROWS);
            build();
            assertThat(opened.rowsReadByBuilds()).isZero();
            assertThat(opened.startupRebuilds()).isZero();
            opened.close(1, TimeUnit.MINUTES, false);
        }
    }

    /** As written by an offline tool, or by a flush whose record was lost. */
    @Test
    public void testSSTableThatTheJournalDoesNotKnow() throws Throwable
    {
        stop();
        Set<SSTableReader> known = Set.copyOf(getCurrentColumnFamilyStore().getLiveSSTables());
        insert(ROWS, ROWS + 30);
        flush();
        Set<SSTableReader> unknown = new HashSet<>(getCurrentColumnFamilyStore().getLiveSSTables());
        unknown.removeAll(known);
        assertThat(unknown).hasSize(1);
        SSTableReader sstable = unknown.iterator().next();
        start();
        assertThat(opened.isResumed()).isTrue();
        assertThat(opened.pending()).isNotEmpty();
        // its ranges are refused at once, and built when the node has started
        assertThat(opened.builds().isDone()).isTrue();
        assertThat(opened.unbuilt().notIndexed())
        .isEqualTo(TokenIntervals.of(sstable.getFirst().getToken().getLongValue(),
                                     sstable.getLast().getToken().getLongValue()));
        assertThat(opened.unbuilt().incomplete()).isEqualTo(TokenIntervals.NONE);
        assertThat(documents()).isEqualTo(ROWS);
        assertThat(opened.rowsReadByBuilds()).isZero();
        build();
        assertThat(documents()).isEqualTo(ROWS + 30);
        assertThat(opened.rowsReadByBuilds()).isEqualTo(30);
        assertThat(opened.startupRebuilds()).isZero();
    }

    /** The sstable of one row is taken away while the node is stopped: only the shard that has its document is lost. */
    @Test
    public void testSSTableGoneWhileStopped() throws Throwable
    {
        Set<SSTableReader> others = Set.copyOf(getCurrentColumnFamilyStore().getLiveSSTables());
        insert(ROWS, ROWS + 1);
        flush();
        Set<SSTableReader> gone = new HashSet<>(getCurrentColumnFamilyStore().getLiveSSTables());
        gone.removeAll(others);
        LiveShards before = stop();
        assertThat(before.shards().size()).isGreaterThan(1);
        getCurrentColumnFamilyStore().getTracker().removeUnsafe(gone);
        Set<Path> directories = directoriesOf(before);

        start();
        assertThat(opened.isResumed()).isTrue();
        assertThat(opened.startupRebuilds()).isEqualTo(1);
        assertThat(opened.shards()).hasSize(before.shards().size());
        assertThat(opened.builds().isDone()).isFalse();
        // that of the shard emptied is deleted
        Set<Path> now = directoriesOf(opened);
        assertThat(now).hasSameSizeAs(directories);
        now.removeAll(directories);
        assertThat(now).hasSize(1);
        assertThat(opened.indexDirectories().get(0).resolve(StartupShards.ORPHANED)).doesNotExist();
        build();
        assertThat(opened.rowsReadByBuilds()).isBetween(1L, ROWS - 1L);
        assertThat(documents()).isEqualTo(ROWS);

        opened.close(1, TimeUnit.MINUTES, false);
        start();
        assertThat(opened.startupRebuilds()).isZero();
        assertThat(documents()).isEqualTo(ROWS);
    }

    /** The way out of an sstable whose builds fail, with the rows that are left of it. */
    @Test
    public void testBrokenSSTableScrubbedWhileStopped() throws Throwable
    {
        SSTableReader broken = failBuildOfABrokenSSTable();
        // the mark of a failed read does not outlive the process
        broken.unmarkSuspect();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        assertThat(table.scrub(true, true, IScrubber.OverwriteTTLMode.NONE, true, 1))
        .isEqualTo(CompactionManager.AllSSTableOpStatus.SUCCESSFUL);
        assertThat(table.getLiveSSTables()).doesNotContain(broken).hasSize(2);
        assertEveryRowIsBuilt();
        assertThat(documents()).isBetween(ROWS + 1L, ROWS + LARGE_ROWS - 1L);
    }

    @Test
    public void testBrokenSSTableRemovedWhileStopped() throws Throwable
    {
        getCurrentColumnFamilyStore().getTracker().removeUnsafe(Set.of(failBuildOfABrokenSSTable()));
        assertEveryRowIsBuilt();
        assertThat(documents()).isEqualTo(ROWS);
    }

    /** @return an sstable of {@link #LARGE_ROWS} rows that no build can read, with the shards closed after a try */
    private SSTableReader failBuildOfABrokenSSTable() throws Throwable
    {
        stop();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        Set<SSTableReader> others = Set.copyOf(table.getLiveSSTables());
        Random random = new Random(1);
        for (int key = ROWS; key < ROWS + LARGE_ROWS; key++)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", key,
                    "{\"b\":\"" + new BigInteger(20_000, random).toString(36) + "\"}");
        flush();
        Set<SSTableReader> added = new HashSet<>(table.getLiveSSTables());
        added.removeAll(others);
        assertThat(added).hasSize(1);
        SSTableReader broken = added.iterator().next();
        try (RandomAccessFile file = new RandomAccessFile(broken.getFilename(), "rw"))
        {
            file.seek(file.length() / 2);
            file.write(new byte[200]);
        }
        if (ChunkCache.instance != null)
            ChunkCache.instance.clear();

        start();
        Config.DiskFailurePolicy policy = DatabaseDescriptor.getDiskFailurePolicy();
        DatabaseDescriptor.setDiskFailurePolicy(Config.DiskFailurePolicy.ignore);
        try
        {
            opened.startBuilds();
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> opened.failedBuilds() > 0);
        }
        finally
        {
            DatabaseDescriptor.setDiskFailurePolicy(policy);
        }
        assertThat(broken.isMarkedSuspect()).isTrue();
        assertThat(opened.unbuilt().notIndexed()).isNotEqualTo(TokenIntervals.NONE);
        opened.close(1, TimeUnit.MINUTES, false);
        return broken;
    }

    private void assertEveryRowIsBuilt() throws Throwable
    {
        start();
        build();
        assertThat(opened.failedBuilds()).isZero();
        assertThat(opened.unbuilt().notIndexed()).isEqualTo(TokenIntervals.NONE);
        assertThat(documents()).isEqualTo(execute("SELECT k FROM %s").size());
    }

    /** The table has dropped its sstables, and the node stops before the shards are emptied. */
    @Test
    public void testTruncateThatDidNotEmptyTheShards() throws Throwable
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        SSTableReader dropped = sstable();
        SSTableRecords records = index.lifecycle().shards().sstableRecords();
        records.committing(TimeUUID.Generator.nextTimeUUID(), OperationType.TRUNCATE_TABLE, null, List.of(dropped),
                           List.of());
        LiveShards before = stop();
        table.getTracker().removeUnsafe(Set.of(dropped));
        insert(0, 5);
        flush();

        start();
        assertThat(opened.isResumed()).isTrue();
        assertThat(opened.startupRebuilds()).isEqualTo(before.shards().size());
        assertThat(documents()).isZero();
        assertThat(opened.builds().isDone()).isFalse();
        build();
        assertThat(documents()).isEqualTo(5);
    }

    /** A change that could not be recorded is not forgotten by the stop of the node. */
    @Test
    public void testUnrecordedChange() throws Throwable
    {
        LiveShards before = index.lifecycle().shards();
        SSTableRecords.recordUnknown(before.journal().journal(), getCurrentColumnFamilyStore().getPartitioner());
        stop();
        start();
        assertThat(opened.startupRebuilds()).isEqualTo(before.shards().size());
        assertThat(documents()).isZero();
        build();
        assertThat(documents()).isEqualTo(ROWS);
        assertThat(opened.needsEmptyShards()).isFalse();
    }

    private void receive(StreamOperation operation)
    {
        SSTableRecords records = index.lifecycle().shards().sstableRecords();
        SSTableReader received = sstable();
        records.committing(TimeUUID.Generator.nextTimeUUID(), OperationType.STREAM, operation, List.of(),
                           List.of(received));
        records.added(List.of(received), false);
    }

    /** What a leaving node streamed is refused by its tokens after the restart too, until it is built. */
    @Test
    public void testReceivedFromANodeThatLeaves() throws Throwable
    {
        receive(StreamOperation.DECOMMISSION);
        stop();
        start();
        assertThat(opened.pending()).isNotEmpty();
        List<PendingEntry> pending = opened.pending();
        assertThat(opened.unbuilt().notIndexed())
        .isEqualTo(UnbuiltRanges.tokensOf(pending.stream().flatMap(entry -> entry.ranges().stream())
                                                 .collect(Collectors.toList())))
        .isNotEqualTo(TokenIntervals.NONE);
        assertThat(opened.builds().isDone()).isTrue();
        opened.startBuilds();
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> opened.unbuilt().notIndexed().equals(TokenIntervals.NONE));
        assertThat(opened.pending()).isEmpty();
        assertThat(opened.startupRebuilds()).isZero();
        assertThat(documents()).isEqualTo(ROWS);
    }

    @Test
    public void testReceivedByAJoiningNode() throws Throwable
    {
        receive(StreamOperation.BOOTSTRAP);
        stop();
        start();
        assertThat(opened.pending()).isNotEmpty();
        assertThat(opened.unbuilt().notIndexed()).isEqualTo(TokenIntervals.NONE);
        assertThat(opened.builds().isDone()).isFalse();
        build();
        assertThat(opened.startupRebuilds()).isZero();
    }

    /** However large, what is left to build is read alone. */
    @Test
    public void testLargeSSTableLeftToBuild() throws Throwable
    {
        receive(StreamOperation.BOOTSTRAP);
        insert(ROWS, 2 * ROWS);
        flush();
        stop();
        long window = DatabaseDescriptor.getRawConfig().json_index.build_window_bytes;
        DatabaseDescriptor.getRawConfig().json_index.build_window_bytes = 1;
        try
        {
            start();
            build();
        }
        finally
        {
            DatabaseDescriptor.getRawConfig().json_index.build_window_bytes = window;
        }
        assertThat(opened.rowsReadByBuilds()).isEqualTo(ROWS);
        assertThat(documents()).isEqualTo(2 * ROWS);
    }

    /** A shard whose files are damaged is replaced, and they are kept aside. */
    @Test
    public void testDamagedShard() throws Throwable
    {
        LiveShards before = stop();
        Path damaged = directoriesOf(before).iterator().next();
        List<Path> commits;
        try (Stream<Path> files = Files.list(damaged))
        {
            commits = files.filter(file -> file.getFileName().toString().startsWith("segments"))
                           .collect(Collectors.toList());
        }
        assertThat(commits).isNotEmpty();
        for (Path commit : commits)
            Files.write(commit, new byte[]{ 1, 2, 3 });

        start();
        assertThat(opened.isResumed()).isTrue();
        assertThat(opened.startupRebuilds()).isEqualTo(1);
        assertThat(damaged).doesNotExist();
        assertThat(damaged.getParent().resolveSibling(StartupShards.ORPHANED)).isDirectory();
        assertThat(opened.builds().isDone()).isFalse();
        build();
        assertThat(documents()).isEqualTo(ROWS);
    }

    /** As a copy of a data directory leaves: the last commit wins, and the other directories are kept aside. */
    @Test
    public void testSeveralDirectoriesOfAShard() throws Throwable
    {
        Set<Path> directories = directoriesOf(stop());
        // two of each, as the directories are listed in any order
        List<Path> stale = new ArrayList<>();
        for (Path directory : directories)
        {
            stale.add(copy(directory, directory.resolveSibling("1000" + directory.getFileName())));
            stale.add(copy(directory, directory.resolveSibling("2000" + directory.getFileName())));
        }
        List<Path> aside = new ArrayList<>();
        for (Path directory : stale)
        {
            aside.add(directory.resolveSibling("." + directory.getFileName()));
            Files.move(directory, aside.get(aside.size() - 1));
        }
        start();
        for (IndexShard shard : opened.shards())
            shard.commit(opened.journal().bootCounter(), opened.journal().durableSequence());
        opened.close(1, TimeUnit.MINUTES, false);
        for (int i = 0; i < stale.size(); i++)
            Files.move(aside.get(i), stale.get(i));

        start();
        assertThat(opened.isResumed()).isTrue();
        assertThat(opened.startupRebuilds()).isZero();
        assertThat(documents()).isEqualTo(ROWS);
        assertThat(directoriesOf(opened)).isEqualTo(directories);
        for (Path directory : directories)
        {
            try (Stream<Path> orphaned = Files.list(directory.getParent().resolveSibling(StartupShards.ORPHANED)))
            {
                assertThat(orphaned.filter(path -> path.getFileName().toString()
                                                       .contains("000" + directory.getFileName() + '-'))
                                   .count()).isGreaterThanOrEqualTo(2);
            }
        }
    }

    private static Path copy(Path from, Path to) throws IOException
    {
        Files.createDirectory(to);
        try (Stream<Path> files = Files.list(from))
        {
            for (Path file : files.collect(Collectors.toList()))
                Files.copy(file, to.resolve(file.getFileName()));
        }
        return to;
    }

    /**
     * The documents of rows that no sstable has are placeholders, before anything replays the commit log. Once the node
     * has started they are made from the rows, or removed.
     */
    @Test
    public void testDocumentsThatWereNotFlushed() throws Throwable
    {
        insert(ROWS, ROWS + 3);
        LiveShards before = index.lifecycle().shards();
        for (ShardQueue queue : before.queues().queues())
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> queue.pending() == 0);
        before.flushes().requestCommits();
        for (ShardQueue queue : before.queues().queues())
            Awaitility.await().atMost(1, TimeUnit.MINUTES)
                      .until(() -> queue.committedChanges() == queue.appliedChanges());
        stop();
        start();
        assertThat(opened.startupRebuilds()).isZero();
        assertThat(documents(QueryDescription.everyDocument())).isEqualTo(ROWS + 3);
        assertThat(documents(QueryDescription.marked(Fields.REINDEX))).isEqualTo(3);
        build();
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> documents(QueryDescription.marked(Fields.REINDEX)) == 0);
        assertThat(documents()).isEqualTo(ROWS + 3);
    }

    /** Without a journal nothing says what the shards lack. */
    @Test
    public void testLostJournal() throws Throwable
    {
        LiveShards before = stop();
        for (Path directory : before.indexDirectories())
            PathUtils.deleteRecursive(directory.resolve(IndexJournal.DIRECTORY));
        start();
        assertThat(opened.isResumed()).isFalse();
        assertThat(opened.startupRebuilds()).isEqualTo(1);
        // above that of the shards deleted
        assertThat(opened.journal().bootCounter()).isEqualTo(2);
        assertThat(documents()).isZero();
        opened.builds().buildTable();
        build();
        assertThat(documents()).isEqualTo(ROWS);
    }

    /** The files of a later format are neither read nor touched. */
    @Test
    public void testUnsupportedFormat() throws Throwable
    {
        LiveShards before = stop();
        List<Path> files = new ArrayList<>();
        for (Path directory : before.indexDirectories())
        {
            try (Stream<Path> journal = Files.walk(directory.resolve(IndexJournal.DIRECTORY)))
            {
                journal.filter(Files::isRegularFile).forEach(files::add);
            }
        }
        assertThat(files).isNotEmpty();
        Set<Path> directories = directoriesOf(before);
        Path unread = files.get(0).resolveSibling("100.log");
        Files.write(unread, JournalFiles.headerOfLaterFormat(getCurrentColumnFamilyStore().metadata().id,
                                                             before.nonce()));
        files.add(unread);
        Map<Path, byte[]> contents = contents(files);
        assertThatThrownBy(this::start).isInstanceOf(IOException.class)
                                       .hasMessageContaining("a format that this release does not read");
        assertThat(directoriesOf(before)).isEqualTo(directories);
        Map<Path, byte[]> after = contents(files);
        for (Path file : files)
            assertThat(after.get(file)).isEqualTo(contents.get(file));
    }

    private static Map<Path, byte[]> contents(List<Path> files) throws IOException
    {
        Map<Path, byte[]> contents = new HashMap<>();
        for (Path file : files)
            contents.put(file, Files.readAllBytes(file));
        return contents;
    }
}
