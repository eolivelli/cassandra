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
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;

import com.google.common.collect.Iterables;
import com.google.common.collect.Sets;
import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.index.json.fault.CrashKind;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultPoints;
import org.apache.cassandra.index.json.fault.NodeCrash;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.TimeUUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Starts of a node whose shards do not have what its table has, for another reason than the writes that a crash loses.
 */
public class JsonIndexRestartLossTest extends JsonIndexCrashTester
{
    /** While the node is down, the files of an older sstable take the place of those of a newer one. */
    @Test
    public void testFilesRestoredOverAKnownSSTable() throws Throwable
    {
        try (Cluster cluster = start(1, 1, Map.of("uuid_sstable_identifiers_enabled", false)))
        {
            IInvokableInstance node = cluster.get(1);
            // with one sstable of each flush in a data directory
            cluster.schemaChange("ALTER TABLE " + TABLE + " WITH compaction = {'class': 'SizeTieredCompactionStrategy'}");
            cluster.schemaChange(CREATE_INDEX);
            awaitBuilt(cluster);
            node.nodetoolResult("disableautocompaction", KEYSPACE).asserts().success();
            insert(cluster, 0, ROWS);
            node.flush(KEYSPACE);
            Map<Path, Path> older = byDirectory(sstables(node));
            for (Path sstable : older.values())
                copyFiles(sstable, Files.createDirectory(sstable.resolveSibling("backup"))
                                        .resolve(sstable.getFileName()));
            Map<Integer, Integer> restored = new TreeMap<>(rows);
            for (int key = 0; key < ROWS; key++)
                write(cluster, key, 1 - key % 2);
            insert(cluster, ROWS, ROWS + 50);
            node.flush(KEYSPACE);
            node.nodetoolResult("compact", KEYSPACE, "docs").asserts().success();
            Map<Path, Path> newer = byDirectory(sstables(node));
            assertThat(newer.keySet()).isEqualTo(older.keySet());
            assertThat(newer.values()).doesNotContainAnyElementsOf(older.values());
            node.shutdown().get();

            // the writes are all in the sstables, and their replay would bring them back
            for (Path log : files(disk.getPath(node.config().getString("commitlog_directory")).resolve("CommitLog")))
                Files.delete(log);
            for (Path directory : newer.keySet())
            {
                for (Path file : files(newer.get(directory)))
                    Files.delete(file);
                copyFiles(directory.resolve("backup").resolve(older.get(directory).getFileName()),
                          newer.get(directory));
            }
            rows.clear();
            rows.putAll(restored);
            node.startup();
            assertAnswers(cluster);
            assertThat(rebuilds(node)).isPositive();
        }
    }

    /** @return the paths of the files of the sstables, without the names of the components */
    private static Set<String> sstables(IInvokableInstance node)
    {
        return node.callOnInstance(() -> {
            Set<String> names = new HashSet<>();
            for (SSTableReader sstable : Keyspace.open(KEYSPACE).getColumnFamilyStore("docs").getLiveSSTables())
                names.add(name(sstable));
            return names;
        });
    }

    /** @return the only sstable of each directory */
    private Map<Path, Path> byDirectory(Set<String> sstables)
    {
        Map<Path, Path> paths = new HashMap<>();
        for (String sstable : sstables)
        {
            Path path = disk.getPath(sstable);
            assertThat(paths.put(path.getParent(), path)).isNull();
        }
        assertThat(paths).isNotEmpty();
        return paths;
    }

    private static String name(SSTableReader sstable)
    {
        return sstable.descriptor.baseFile().toPath().toString();
    }

    private static List<Path> files(Path sstable) throws IOException
    {
        List<Path> files = new ArrayList<>();
        try (DirectoryStream<Path> all = Files.newDirectoryStream(sstable.getParent(), sstable.getFileName() + "-*"))
        {
            all.forEach(files::add);
        }
        assertThat(files).isNotEmpty();
        return files;
    }

    private static void copyFiles(Path from, Path to) throws IOException
    {
        for (Path file : files(from))
        {
            String component = file.getFileName().toString().substring(from.getFileName().toString().length());
            Files.copy(file, to.resolveSibling(to.getFileName() + component));
        }
    }

    /** No journal can record a rebuild from nothing: the shards keep what they have, and a crash loses nothing. */
    @Test
    public void testCrashBeforeTheRecordOfARebuild() throws Throwable
    {
        try (Cluster cluster = start(1, 1))
        {
            IInvokableInstance node = cluster.get(1);
            createRows(cluster, node);
            node.flush(KEYSPACE);
            Set<String> before = sstables(node);
            write(cluster, ROWS, 1);
            node.flush(KEYSPACE);
            String dropped = Iterables.getOnlyElement(Sets.difference(sstables(node), before));
            commitShards(node);
            // an sstable that leaves the table without a rewrite: only a build from empty shards removes its documents
            node.runOnInstance(() -> {
                ColumnFamilyStore table = Keyspace.open(KEYSPACE).getColumnFamilyStore("docs");
                SSTableReader sstable = Iterables.find(table.getLiveSSTables(), each -> name(each).equals(dropped));
                LiveShards shards = index().lifecycle().shards();
                shards.sstableRecords().committing(TimeUUID.Generator.nextTimeUUID(),
                                                   OperationType.REMOVE_UNREADEABLE, null, List.of(sstable),
                                                   List.of());
                table.getTracker().removeUnsafe(Set.of(sstable));
                assertThat(shards.needsEmptyShards()).isTrue();
            });
            try (Fault journal = FaultPoints.fail(JOURNAL + 1, () -> new IOException("broken disk")))
            {
                node.nodetoolResult("rebuild_index", KEYSPACE, "docs", "docs_index").asserts().failure();
                assertThat(journal.hits()).isPositive();
                NodeCrash.crash(cluster, node, disk, CrashKind.PROCESS);
            }
            // the file of that sstable is still there
            node.startup();
            assertAnswers(cluster);
            // the shard of its row
            assertThat(rebuilds(node)).isEqualTo(1);
            assertThat(node.logs().grep("is built again from the whole table").getResult()).isEmpty();
        }
    }

    /**
     * Another index gets the documents, as when two are created at once, then loses them: the index is built from the
     * table, and a restart finds it whole.
     */
    @Test
    public void testIndexThatLostTheDocuments() throws Throwable
    {
        try (Cluster cluster = start(1, 1))
        {
            IInvokableInstance node = cluster.get(1);
            cluster.schemaChange(CREATE_INDEX);
            awaitBuilt(cluster);
            insert(cluster, 0, ROWS);
            String winner = node.callOnInstance(JsonIndexRestartLossTest::injectWinner);
            assertThat(node.callOnInstance(() -> index().lifecycle().shards() == null)).isTrue();
            for (int key = 0; key < ROWS; key += 3)
                write(cluster, key, 1 - key % 2);
            for (int key = 1; key < ROWS; key += 3)
                delete(cluster, key);
            insert(cluster, ROWS, ROWS + 50);
            cluster.schemaChange("DROP INDEX " + KEYSPACE + '.' + winner);
            insert(cluster, ROWS + 50, ROWS + 60);
            assertAnswers(cluster);
            node.flush(KEYSPACE);
            node.shutdown().get();
            node.startup();
            assertAnswers(cluster);
            assertNoRebuild(node);
        }
    }

    /** @return the name of an index that has the documents instead of the first one, as its id is lower */
    private static String injectWinner()
    {
        UUID loser = UUID.nameUUIDFromBytes("docs_index".getBytes());
        int suffix = 0;
        while (UUID.nameUUIDFromBytes(("docs_" + suffix).getBytes()).compareTo(loser) > 0)
            suffix++;
        String name = "docs_" + suffix;
        TableMetadata table = Keyspace.open(KEYSPACE).getColumnFamilyStore("docs").metadata();
        Map<String, String> options = new HashMap<>();
        options.put("class_name", "JsonIndex");
        options = new HashMap<>(IndexOptions.complete(options, TableIndexes.of(table).documentLimits(),
                                                      Integer.MAX_VALUE));
        options.put("target", "doc");
        IndexMetadata winner = IndexMetadata.fromSchemaMetadata(name, IndexMetadata.Kind.CUSTOM, options);
        TableMetadata updated = table.unbuild().indexes(table.indexes.with(winner)).build();
        Schema.instance.transform(schema -> {
            KeyspaceMetadata keyspace = schema.getNullable(updated.keyspace);
            return schema.withAddedOrUpdated(keyspace.withSwapped(keyspace.tables.withSwapped(updated)));
        }, false);
        return name;
    }
}
