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

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DiskBoundaries;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.dht.BootStrapper;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.engine.QueryDescription;
import org.apache.cassandra.index.json.engine.SearchCursor;
import org.apache.cassandra.index.json.engine.SearchRequest;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.journal.Checkpoint;
import org.apache.cassandra.index.json.journal.JournalState;
import org.apache.cassandra.index.json.shard.DirectoryView;
import org.apache.cassandra.index.json.shard.DirectoryViews;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.index.json.shard.ShardPaths;
import org.apache.cassandra.index.json.shard.ShardSlices;
import org.apache.cassandra.index.json.write.IndexerPool;
import org.apache.cassandra.index.json.write.RefreshScheduler;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.concurrent.Ref;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * With two data directories, the shards of an index are placed in both by the boundaries of the disks, and each write
 * reaches the shard of its token.
 */
public class LiveShardsDataDirectoriesTest extends CQLTester
{
    private static final long INTERVAL_MS = TimeUnit.HOURS.toMillis(1);
    private static final int ROWS = 500;

    private StorageCompatibilityMode mode;
    private boolean allowCreate;

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization(() -> {
            Config config = DatabaseDescriptor.loadConfig();
            String first = config.data_file_directories[0];
            config.data_file_directories = new String[]{ first, first + "-second" };
            config.json_index.refresh_interval_ms = (int) INTERVAL_MS;
            config.json_index.refresh_max_interval_ms = (int) INTERVAL_MS;
            return config;
        });
        prePrepareServer();
        prepareServer();
        // the disks of a table are split by the tokens of the node
        TokenMetadata tokens = StorageService.instance.getTokenMetadata();
        tokens.clearUnsafe();
        tokens.updateNormalTokens(BootStrapper.getRandomTokens(tokens, 16), FBUtilities.getBroadcastAddressAndPort());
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
    public void restore()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        DatabaseDescriptor.getRawConfig().json_index.allow_create = allowCreate;
    }

    @Test
    public void testShardsInEveryDataDirectory() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        JsonIndex index = (JsonIndex) table.indexManager.getIndexByName("docs");
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        LiveShards shards = index.lifecycle().shards();
        String nonce = index.lifecycle().view().nonce();

        DiskBoundaries boundaries = table.getDiskBoundaries();
        assertThat(boundaries.directories).hasSize(2);
        int perDirectory = ShardSlices.initialCountPerDirectory(IndexerPool.node().threads(), 2);
        List<ShardSlices.Planned> planned = ShardSlices.plan(boundaries, table.getPartitioner(), perDirectory);
        assertThat(shards.shards()).hasSize(planned.size());
        // the views of the two directories are not mistaken for each other
        Set<Long> viewIds = new HashSet<>();
        for (DirectoryViews directory : shards.views())
        {
            Ref<DirectoryView> view = directory.acquire();
            viewIds.add(view.get().id());
            view.release();
        }
        assertThat(viewIds).hasSize(2);
        Set<Path> used = new HashSet<>();
        for (int i = 0; i < planned.size(); i++)
        {
            IndexShard shard = shards.shards().get(i);
            assertThat(shard.lastCommit().slice()).isEqualTo(planned.get(i).slice());
            Directories.DataDirectory data = boundaries.directories.get(planned.get(i).directory());
            Path tableDirectory = ShardPaths.tableDirectory(table.getDirectories(), data);
            Path directory = ShardPaths.shardDirectory(tableDirectory, nonce, IndexJournal.FIRST_GENERATION, i);
            assertThat(directory).isDirectory();
            used.add(ShardPaths.indexDirectory(tableDirectory, nonce));
        }
        assertThat(used).hasSize(2);
        assertThat(shards.indexDirectories()).containsExactlyInAnyOrderElementsOf(used);
        // each of the two directories has a copy of the journal, whose first checkpoint names the shards
        Set<Checkpoint> checkpoints = new HashSet<>();
        for (Path directory : used)
        {
            List<Path> files = IndexJournalTest.files(directory.resolve("journal"));
            assertThat(files).hasSize(1);
            checkpoints.add(IndexJournalTest.read(files.get(0)));
        }
        assertThat(checkpoints).hasSize(1);
        assertThat(checkpoints.iterator().next().shards())
        .isEqualTo(shards.journal().journal().read(JournalState::checkpoint).shards());

        for (int key = 0; key < ROWS; key++)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", key, "{\"a\":" + key + '}');
        for (ShardQueue queue : shards.queues().queues())
            assertThat(queue.barrier().await(1, TimeUnit.MINUTES)).isTrue();
        long due = nanoTime() + TimeUnit.MILLISECONDS.toNanos(INTERVAL_MS);
        RefreshScheduler.node().tick(due).get(1, TimeUnit.MINUTES);

        // every document is in the shard of its token, and the two directories have some
        int total = 0;
        Set<Integer> directoriesWithDocuments = new HashSet<>();
        for (int i = 0; i < planned.size(); i++)
        {
            IndexShard shard = shards.shards().get(i);
            List<Long> tokens = tokens(shard);
            for (long token : tokens)
                assertThat(shard.lastCommit().slice().contains(new Murmur3Partitioner.LongToken(token))).isTrue();
            total += tokens.size();
            if (!tokens.isEmpty())
                directoriesWithDocuments.add(planned.get(i).directory());
        }
        assertThat(total).isEqualTo(ROWS);
        assertThat(directoriesWithDocuments).hasSize(2);

        dropIndex("DROP INDEX %s.docs");
        index.lifecycle().closing().get(1, TimeUnit.MINUTES);
        for (Path directory : used)
        {
            assertThat(directory).doesNotExist();
            assertThat(directory.getParent()).doesNotExist();
        }
    }

    /** @return the tokens of the documents of the shard */
    private static List<Long> tokens(IndexShard shard) throws Exception
    {
        List<Long> tokens = new ArrayList<>();
        try (ShardReader reader = shard.engine().acquireReader();
             SearchCursor cursor = reader.search(SearchRequest.builder(QueryDescription.everyDocument(),
                                                                       TokenIntervals.ALL, 2 * ROWS).build()))
        {
            while (cursor.next())
                tokens.add(cursor.token());
            assertThat(cursor.isExhausted()).isTrue();
        }
        return tokens;
    }
}
