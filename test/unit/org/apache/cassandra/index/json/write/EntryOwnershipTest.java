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

package org.apache.cassandra.index.json.write;

import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

import com.google.common.base.Strings;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.memtable.AbstractAllocatorMemtable;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.space.ParseSpace;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.memory.NativePool;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The write entries own their memory: on every memtable type that can hold the table, with memtables off heap, the
 * entries queued before a flush, whose memtable memory is freed and used again, keep their values.
 */
@RunWith(Parameterized.class)
public class EntryOwnershipTest extends CQLTester
{
    private static final int ROWS = 200;

    @Parameterized.Parameter
    public String memtable;

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> memtables()
    {
        return List.of(new Object[]{ "skiplist" },
                       new Object[]{ "skiplist_sharded" },
                       new Object[]{ "skiplist_sharded_locking" },
                       new Object[]{ "skiplist_remapped" },
                       new Object[]{ "trie" },
                       new Object[]{ "trie_stage1" },
                       new Object[]{ "trie_stage2" },
                       new Object[]{ "trie_stage3" });
    }

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private StorageCompatibilityMode mode;
    private boolean allowCreate;
    private IndexerPool pool;
    private QueueFixture.OnTable opened;

    /** Hides the one of {@link CQLTester}, to choose the memory of the memtables before the server starts. */
    @BeforeClass
    public static void setUpClass()
    {
        prePrepareServer();
        try
        {
            Field field = DatabaseDescriptor.class.getDeclaredField("conf");
            field.setAccessible(true);
            ((Config) field.get(null)).memtable_allocation_type = Config.MemtableAllocationType.offheap_objects;
        }
        catch (ReflectiveOperationException e)
        {
            throw new AssertionError(e);
        }
        prepareServer();
    }

    @Before
    public void allowCreate()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        allowCreate = DatabaseDescriptor.getRawConfig().json_index.allow_create;
        DatabaseDescriptor.getRawConfig().json_index.allow_create = true;
    }

    @After
    public void restore() throws Exception
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        DatabaseDescriptor.getRawConfig().json_index.allow_create = allowCreate;
        if (opened != null)
            opened.close();
    }

    private static String document(int key)
    {
        return "{\"key\":" + key + ",\"text\":\"" + Strings.repeat(Integer.toString(key), 40) + "\"}";
    }

    @Test
    public void testEntriesOwnTheirMemory() throws Throwable
    {
        assertThat(AbstractAllocatorMemtable.MEMORY_POOL).isInstanceOf(NativePool.class);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text) WITH memtable = '" + memtable + "'");
        // the index stays not queryable: nothing builds it
        createIndexAsync("CREATE CUSTOM INDEX ON %s (doc) USING 'JsonIndex'");
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        JsonIndex index = (JsonIndex) table.indexManager.listIndexes().iterator().next();
        QueueFixture.closeLiveShards(index);

        // the threads are not started: the entries stay queued
        pool = new IndexerPool(1, new ParseSpace(1L << 30), () -> Long.MAX_VALUE);
        opened = new QueueFixture.OnTable(table, index, pool, folder.getRoot().toPath());
        ShardQueue queue = opened.queue;

        for (int key = 0; key < ROWS; key++)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", key, document(key));
        flush();
        // the memory of the flushed memtable is used again
        for (int key = ROWS; key < 2 * ROWS; key++)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", key, document(key));
        execute("DELETE FROM %s WHERE k = ?", 0);
        flush();
        for (int key = 2 * ROWS; key < 3 * ROWS; key++)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", key, document(key));

        List<QueueEntry> entries = queue.queuedEntries();
        assertThat(entries).hasSize(3 * ROWS + 1);
        Map<Integer, Long> epochs = new HashMap<>();
        TreeSet<Long> distinct = new TreeSet<>();
        boolean deleted = false;
        for (QueueEntry entry : entries)
        {
            int key = entry.key().getKey().getInt(entry.key().getKey().position());
            assertThat(entry.kind()).isEqualTo(QueueEntry.Kind.WRITE);
            assertThat(entry.key().getKey().hasArray()).isTrue();
            if (entry.isDeletion())
            {
                assertThat(key).isZero();
                deleted = true;
                continue;
            }
            ByteBuffer value = entry.value();
            assertThat(value.hasArray()).isTrue();
            assertThat(StandardCharsets.UTF_8.decode(value).toString()).isEqualTo(document(key));
            epochs.put(key, entry.epoch());
            distinct.add(entry.epoch());
        }
        assertThat(deleted).isTrue();
        // an epoch for each memtable, in their order
        assertThat(distinct).hasSize(3);
        assertThat(epochs.get(0)).isEqualTo(distinct.first()).isEqualTo(1L << 32 | 1);
        assertThat(epochs.get(ROWS)).isEqualTo(distinct.higher(distinct.first()));
        assertThat(epochs.get(2 * ROWS)).isEqualTo(distinct.last());
        assertThat(QueueSpace.writes().used()).isPositive();
    }
}
