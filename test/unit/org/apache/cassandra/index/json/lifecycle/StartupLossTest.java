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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.awaitility.Awaitility;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.engine.QueryDescription;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Starts of the node after a loss that the index has to know of: another sstable in the place of one, an
 * sstable not built. It is whole then, or refuses its queries until it is.
 */
public class StartupLossTest extends CQLTester
{
    private static final int ROWS = 1000;

    private StorageCompatibilityMode mode;
    private boolean allowCreate;
    private JsonIndex index;
    private LiveShards opened;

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
        if (opened != null)
            opened.close(1, TimeUnit.MINUTES, true);
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        DatabaseDescriptor.getRawConfig().json_index.allow_create = allowCreate;
    }

    private void createIndexedRows() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        getCurrentColumnFamilyStore().disableAutoCompaction();
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
        index = awaitInitialized("docs");
        insert(0, ROWS);
        flush();
    }

    private JsonIndex awaitInitialized(String name) throws Exception
    {
        JsonIndex created = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(name);
        created.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        return created;
    }

    private void insert(int from, int to) throws Throwable
    {
        for (int key = from; key < to; key++)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", key, "{\"a\":" + key + '}');
    }

    private void open() throws IOException
    {
        opened = LiveShards.open(getCurrentColumnFamilyStore(), index.lifecycle().view(), index.writes(), true,
                                 reason -> {}, () -> {}, () -> {}, () -> {});
    }

    private void start() throws IOException
    {
        open();
        assertThat(opened.isResumed()).isTrue();
        opened.buildPending(getCurrentColumnFamilyStore());
    }

    private void build()
    {
        opened.startBuilds();
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> opened.builds().isDone() && opened.pending().isEmpty());
    }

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

    /** Refused, or whole: what every state after a start has to be. */
    private void assertRefusedOrWhole(long rows) throws IOException
    {
        long documents = documents(opened);
        if (opened.builds().isDone() && opened.notIndexed().equals(TokenIntervals.NONE))
            assertThat(documents).isEqualTo(rows);
    }

    private SSTableReader add(int from, int to) throws Throwable
    {
        Set<SSTableReader> before = Set.copyOf(getCurrentColumnFamilyStore().getLiveSSTables());
        insert(from, to);
        flush();
        List<SSTableReader> added = new ArrayList<>(getCurrentColumnFamilyStore().getLiveSSTables());
        added.removeAll(before);
        assertThat(added).hasSize(1);
        return added.get(0);
    }

    /** An sstable restored from a backup over one of the same id: with uuid_sstable_identifiers_enabled: false. */
    @Test
    public void testOtherSSTableWithTheIdOfAKnownOne() throws Throwable
    {
        boolean uuids = DatabaseDescriptor.getRawConfig().uuid_sstable_identifiers_enabled;
        DatabaseDescriptor.getRawConfig().uuid_sstable_identifiers_enabled = false;
        try
        {
            createIndexedRows();
            ColumnFamilyStore table = getCurrentColumnFamilyStore();
            SSTableReader known = table.getLiveSSTables().iterator().next();
            index.lifecycle().closeShards(false);

            SSTableReader backup = add(ROWS, ROWS + 200);
            Descriptor id = known.descriptor;
            Descriptor from = backup.descriptor;
            Set<Component> components = Set.copyOf(backup.components());
            Path copies = Files.createTempDirectory("backup");
            for (Component component : components)
                Files.copy(from.fileFor(component).toPath(), copies.resolve(component.name()));
            Set<Component> old = Set.copyOf(known.components());
            table.getTracker().removeUnsafe(Set.of(known, backup));
            for (Component component : old)
                Files.deleteIfExists(id.fileFor(component).toPath());
            for (Component component : components)
                Files.copy(copies.resolve(component.name()), id.fileFor(component).toPath());
            table.getTracker().addInitialSSTables(List.of(SSTableReader.open(table, id)));
            assertThat(execute("SELECT k FROM %s").size()).isEqualTo(200);

            start();
            assertRefusedOrWhole(200);
            build();
            assertThat(documents(opened)).isEqualTo(200);
        }
        finally
        {
            DatabaseDescriptor.getRawConfig().uuid_sstable_identifiers_enabled = uuids;
        }
    }

    /** The queries were refused until its build before the stop. */
    @Test
    public void testSmallImportLeftToBuild() throws Throwable
    {
        createIndexedRows();
        LiveShards before = index.lifecycle().shards();
        SSTableReader imported = add(ROWS, ROWS + 1);
        // as if it had come by an import
        SSTableRecords records = before.sstableRecords();
        records.committing(TimeUUID.Generator.nextTimeUUID(), OperationType.UNKNOWN, StreamOperation.BULK_LOAD,
                           List.of(), List.of(imported));
        records.added(List.of(imported), false);
        index.lifecycle().closeShards(false);
        start();
        assertThat(opened.pending()).isNotEmpty();
        // refused by node, as IndexLifecycle.refuseByNode did before the stop
        assertThat(opened.builds().isDone()).isFalse();
    }

    /** Nothing says where it came from: its rows can be acknowledged writes that every replica has only this way. */
    @Test
    public void testSmallSSTableThatTheJournalDoesNotKnow() throws Throwable
    {
        createIndexedRows();
        index.lifecycle().closeShards(false);
        add(ROWS, ROWS + 1);
        start();
        assertThat(opened.pending()).isNotEmpty();
        assertThat(opened.builds().isDone()).isFalse();
        build();
        assertThat(documents(opened)).isEqualTo(ROWS + 1);
    }
}
