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

import java.util.List;
import java.util.stream.Collectors;

import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.awaitility.Awaitility;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The drain of a node with JSON indexes. A class of its own, since nothing can be written afterwards.
 */
public class JsonIndexDrainTest extends CQLTester
{
    private static final int ROWS = 500;

    /** The tables stay: a drained node drops none. */
    @Override
    public void afterTest()
    {
    }

    @Test
    public void testDrain() throws Throwable
    {
        requireNetwork();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        DatabaseDescriptor.getRawConfig().json_index.allow_create = true;

        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        String dropped = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING 'JsonIndex'");
        execute("INSERT INTO %s (k, doc) VALUES (1, '{\"a\": 1}')");
        dropIndex("DROP INDEX %s." + dropped);

        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        String name = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING 'JsonIndex'");
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        JsonIndex index = (JsonIndex) table.indexManager.getIndexByName(name);
        Awaitility.await().until(() -> table.indexManager.isIndexQueryable(index));
        for (int k = 0; k < ROWS; k++)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", k, "{\"a\": " + k + '}');
        LiveShards shards = index.lifecycle().shards();
        assertThat(threads()).anyMatch(thread -> thread.contains("JsonIndexer"))
                             .anyMatch(thread -> thread.contains("JsonIndexMerge"));

        StorageService.instance.drain();

        assertThat(threads()).isEmpty();
        assertThat(index.lifecycle().shards()).isNull();
        assertThat(table.indexManager.isIndexQueryable(index)).isFalse();
        // the flush of the drain waited for the writes and committed them
        assertThat(table.getLiveSSTables()).isNotEmpty();
        assertThat(shards.flushes().expiredWaits()).isZero();
        assertThat(shards.queues().queues()).noneMatch(ShardQueue::hasFailed);
        assertThat(shards.droppedEntries()).isZero();
    }

    /** @return the names of the live threads of the JSON indexes */
    private static List<String> threads()
    {
        return Thread.getAllStackTraces().keySet().stream()
                     .map(Thread::getName)
                     .filter(name -> name.contains("JsonIndex"))
                     .collect(Collectors.toList());
    }
}
