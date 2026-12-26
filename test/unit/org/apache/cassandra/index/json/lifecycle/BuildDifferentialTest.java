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

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.awaitility.Awaitility;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The answers of an index that is built beside random writes, deletions, flushes, compactions and truncates, against a
 * scan of the table.
 */
public class BuildDifferentialTest extends CQLTester
{
    private static final long SEED = 7400;
    private static final int ROUNDS = 4;
    private static final int KEYS = 6000;
    /** The keys from here on are written once, before the index. */
    private static final int WRITTEN_ONCE = 1_000_000;
    private static final int VALUES = 10;
    private static final int MAX_TTL_SECONDS = 2;
    private static final String PADDING = "x".repeat(300);

    private StorageCompatibilityMode mode;
    private boolean allowCreate;

    @Before
    public void allowCreate()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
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
    public void testAnswersAreThoseOfTheTable() throws Throwable
    {
        for (int round = 0; round < ROUNDS; round++)
            testRound(SEED + round, round % 2 == 0 ? 0 : 864000, round % 4 == 3);
    }

    /**
     * @param gcGraceSeconds 0 lets the compactions purge the deletions at once
     */
    private void testRound(long seed, int gcGraceSeconds, boolean truncates) throws Throwable
    {
        String message = "seed " + seed;
        Random random = new Random(seed);
        // the purge check of a compaction misses the rows that are flushed while it runs: a deletion newer than such a
        // row is then purged, and the deleted row comes back in the table without a write that the index could see
        boolean oldTimestamps = gcGraceSeconds > 0;
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text, other int) WITH gc_grace_seconds = " +
                    gcGraceSeconds);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        table.disableAutoCompaction();
        for (int key = 0; key < KEYS; key++)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?) USING TIMESTAMP 1000", key, document(key % VALUES));
        for (int key = 0; key < 500; key++)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", WRITTEN_ONCE + key, "{\"a\":77}");
        for (int i = 0; i < KEYS; i++)
        {
            operation(random, oldTimestamps);
            if (i % 1700 == 1699)
                table.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        }

        AtomicBoolean stop = new AtomicBoolean();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        List<Thread> threads = new ArrayList<>();
        for (int i = 0; i < 2; i++)
        {
            Random own = new Random(random.nextLong());
            threads.add(new Thread(() -> repeat(stop, failure, () -> operation(own, oldTimestamps))));
        }
        Random own = new Random(random.nextLong());
        AtomicBoolean truncate = new AtomicBoolean(truncates);
        threads.add(new Thread(() -> repeat(stop, failure, () -> {
            // spreads the flushes over the build
            Thread.sleep(own.nextInt(60));
            table.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
            if (own.nextInt(3) == 0)
                compact(table);
            if (truncate.getAndSet(false))
                execute("TRUNCATE %s");
        })));
        JsonIndex index;
        try
        {
            for (Thread thread : threads)
                thread.start();
            index = createDocumentIndex();
            awaitQueryable(table, index);
            // the first answer has every row written before the index
            if (!truncates)
                assertThat(indexed("{\"a\": 77}")).as(message).hasSize(500);
        }
        finally
        {
            stop.set(true);
            for (Thread thread : threads)
                thread.join();
        }
        assertThat(failure.get()).as(message).isNull();
        long written = FBUtilities.nowInSeconds();

        awaitQueryable(table, index);
        for (ShardQueue queue : index.lifecycle().shards().queues().queues())
        {
            // the second one waits for the rows that the first entries asked to read again
            assertThat(queue.barrier().await(1, TimeUnit.MINUTES)).isTrue();
            assertThat(queue.barrier().await(1, TimeUnit.MINUTES)).isTrue();
            queue.refresh();
        }
        // so that no value expires between the two answers
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> FBUtilities.nowInSeconds() > written + MAX_TTL_SECONDS);
        assertSameAnswers(message);
        dropTable("DROP TABLE %s");
    }

    private static void repeat(AtomicBoolean stop, AtomicReference<Throwable> failure, Operation operation)
    {
        try
        {
            while (!stop.get())
                operation.run();
        }
        catch (Throwable t)
        {
            failure.compareAndSet(null, t);
        }
    }

    private void operation(Random random, boolean oldTimestamps) throws Throwable
    {
        int key = random.nextInt(KEYS + 500);
        String document = document(random.nextInt(VALUES));
        // a few timestamps shared by many writes: ties, and writes older than what is stored
        long old = 1000 + random.nextInt(5);
        int kind = random.nextInt(20);
        if (!oldTimestamps && (kind == 9 || kind == 10 || kind == 13 || kind == 16))
            kind = 0;
        if (kind < 9)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", key, document);
        else if (kind < 11)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?) USING TIMESTAMP ?", key, document, old);
        else if (kind < 13)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?) USING TTL ?", key, document,
                    1 + random.nextInt(MAX_TTL_SECONDS));
        else if (kind < 14)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?) USING TTL 10000 AND TIMESTAMP ?", key, document, old);
        else if (kind < 16)
            execute("DELETE FROM %s WHERE k = ?", key);
        else if (kind < 17)
            execute("DELETE FROM %s USING TIMESTAMP ? WHERE k = ?", old, key);
        else if (kind < 18)
            execute("DELETE doc FROM %s WHERE k = ?", key);
        else
            execute("INSERT INTO %s (k, other) VALUES (?, 1)", key);
    }

    private static String document(int value)
    {
        return "{\"a\":" + value + ",\"p\":\"" + PADDING + "\"}";
    }

    /** The history of the compactions has the columns of the mode that the node started with. */
    private synchronized void compact(ColumnFamilyStore table)
    {
        table.forceMajorCompaction();
    }

    private synchronized JsonIndex createDocumentIndex()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        return (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
    }

    private static void awaitQueryable(ColumnFamilyStore table, JsonIndex index)
    {
        Awaitility.await().pollInterval(1, TimeUnit.MILLISECONDS).atMost(3, TimeUnit.MINUTES)
                  .until(() -> table.indexManager.isIndexQueryable(index));
    }

    private void assertSameAnswers(String message) throws Throwable
    {
        List<Set<Integer>> byValue = new ArrayList<>();
        for (int value = 0; value < VALUES; value++)
            byValue.add(new TreeSet<>());
        Set<Integer> not3 = new TreeSet<>();
        for (UntypedResultSet.Row row : execute("SELECT k, doc FROM %s"))
        {
            if (!row.has("doc"))
                continue;
            int key = row.getInt("k");
            int value = row.getString("doc").charAt(5) - '0';
            if (key < WRITTEN_ONCE)
                byValue.get(value).add(key);
            if (value != 3)
                not3.add(key);
        }
        for (int value = 0; value < VALUES; value++)
        {
            assertThat(indexed("{\"a\": " + value + '}')).as("%s, value %s", message, value)
                                                         .isEqualTo(byValue.get(value));
        }
        assertThat(indexed("{\"a\": {\"$ne\": 3}}")).as(message).isEqualTo(not3);
    }

    private Set<Integer> indexed(String filter) throws Throwable
    {
        Set<Integer> keys = new TreeSet<>();
        for (UntypedResultSet.Row row : execute("SELECT k FROM %s WHERE expr(docs, '{\"filter\": " + filter + "}')"))
            assertThat(keys.add(row.getInt("k"))).isTrue();
        return keys;
    }

    private interface Operation
    {
        void run() throws Throwable;
    }
}
