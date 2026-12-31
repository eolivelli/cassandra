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
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexExpressionUnavailableException;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.engine.EngineProbe;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FSDirectory;
import org.awaitility.Awaitility;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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

    private ColumnFamilyStore table;
    private JsonIndex index;
    private LiveShards shards;

    @Test
    public void testDrain() throws Throwable
    {
        writeAndDrain();

        assertThat(threads()).isEmpty();
        assertThat(index.lifecycle().shards()).isNull();
        // the other nodes know that this one stops: its index is not being built, though it answers no read
        assertThat(IndexStatusManager.instance.getIndexStatus(FBUtilities.getBroadcastAddressAndPort(), KEYSPACE,
                                                              index.getIndexMetadata().name))
        .isEqualTo(Index.Status.BUILD_SUCCEEDED);
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE expr(" + index.getIndexMetadata().name + ", '{}')"))
        .isInstanceOf(IndexExpressionUnavailableException.class)
        .hasMessageContaining("has no shard open");
        // the flush of the drain committed the writes, before the shards were closed
        assertThat(committedDocuments()).isEqualTo(ROWS);
        assertThat(shards.flushes().expiredWaits()).isZero();
        assertThat(shards.queues().queues()).noneMatch(ShardQueue::hasFailed);
        assertThat(shards.droppedEntries()).isZero();
        for (IndexShard shard : shards.shards())
            assertThat(EngineProbe.openViews(shard.engineBehindTheQueue())).isZero();
    }

    protected void writeAndDrain() throws Throwable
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
        table = getCurrentColumnFamilyStore();
        index = (JsonIndex) table.indexManager.getIndexByName(name);
        Awaitility.await().until(() -> table.indexManager.isIndexQueryable(index));
        for (int k = 0; k < ROWS; k++)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", k, "{\"a\": " + k + '}');
        shards = index.lifecycle().shards();
        assertThat(threads()).anyMatch(thread -> thread.contains("JsonIndexer"))
                             .anyMatch(thread -> thread.contains("JsonIndexMerge"));

        StorageService.instance.drain();
    }

    private int committedDocuments() throws IOException
    {
        int documents = 0;
        for (Path indexDirectory : shards.indexDirectories())
        {
            Set<Path> commits;
            try (Stream<Path> files = Files.walk(indexDirectory))
            {
                commits = files.filter(file -> file.getFileName().toString().startsWith("segments_"))
                               .map(Path::getParent).collect(Collectors.toSet());
            }
            for (Path commit : commits)
            {
                try (Directory directory = FSDirectory.open(commit);
                     DirectoryReader reader = DirectoryReader.open(directory))
                {
                    documents += reader.numDocs();
                }
            }
        }
        return documents;
    }

    /** @return the names of the live threads of the JSON indexes */
    protected static List<String> threads()
    {
        return Thread.getAllStackTraces().keySet().stream()
                     .map(Thread::getName)
                     .filter(name -> name.contains("JsonIndex"))
                     .collect(Collectors.toList());
    }
}
