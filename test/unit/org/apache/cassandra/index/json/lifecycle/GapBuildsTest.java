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
import java.util.List;
import java.util.Set;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.slf4j.LoggerFactory;

import org.awaitility.Awaitility;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.DurationSpec;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.builds.TableBuilds;
import org.apache.cassandra.index.json.builds.UnbuiltRanges;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultPointRule;
import org.apache.cassandra.index.json.fault.FaultPoints;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.index.json.write.TableQueuesAccess;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.concurrent.Refs;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A shard that dropped writes, on a node that goes on: its slice alone is refused until the rows are built from the
 * sstables of the flushes, and is then answered as the table is.
 */
@RunWith(BMUnitRunner.class)
@BMRules(rules = { @BMRule(name = "a batch applied to a shard",
                           targetClass = "org.apache.cassandra.index.json.write.ShardQueue",
                           targetMethod = "apply",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    GapBuildsTest.APPLY + "\")"),
                   @BMRule(name = "no directory stalls while a test holds a batch",
                           targetClass = "org.apache.cassandra.index.json.write.IndexerPool",
                           targetMethod = "detectStalls",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "return"),
                   @BMRule(name = "a flush of a table of the test",
                           targetClass = "org.apache.cassandra.db.lifecycle.Tracker",
                           targetMethod = "replaceFlushed",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           condition = "$0.cfstore.keyspace.getName().startsWith(\"cql_test_keyspace\")",
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    GapBuildsTest.END_FLUSH + "\")"),
                   @BMRule(name = "the sstables to build are chosen",
                           targetClass = "org.apache.cassandra.index.json.lifecycle.GapBuilds",
                           targetMethod = "build()",
                           targetLocation = "AFTER INVOKE org.apache.cassandra.index.json.lifecycle.SSTableRecords" +
                                            ".gaps" + FaultPointRule.COMPILE,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    GapBuildsTest.CHOSEN + "\")"),
                   @BMRule(name = "a read of a base row",
                           targetClass = "org.apache.cassandra.index.json.write.TableRows",
                           targetMethod = "read",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    GapBuildsTest.BASE_READ + "\")"),
                   @BMRule(name = "a look for the sstables to build",
                           targetClass = "org.apache.cassandra.index.json.lifecycle.SSTableRecords",
                           targetMethod = "gaps",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    GapBuildsTest.LOOK + "\")"),
                   @BMRule(name = "the second look before a slice is served again",
                           targetClass = "org.apache.cassandra.index.json.lifecycle.GapBuilds",
                           targetMethod = "buildAndServe",
                           targetLocation = "AT INVOKE org.apache.cassandra.index.json.write.ShardQueue.endMisses" +
                                            FaultPointRule.COMPILE,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    GapBuildsTest.SECOND_LOOK + "\")"),
                   @BMRule(name = "a sync of a journal",
                           targetClass = "org.apache.cassandra.index.json.journal.JournalCopy",
                           targetMethod = "sync",
                           targetLocation = "AT INVOKE force" + FaultPointRule.COMPILE,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    GapBuildsTest.SYNC_JOURNAL + "\")"),
                   @BMRule(name = "writes that wait for memtable space",
                           targetClass = "org.apache.cassandra.utils.memory.MemtablePool",
                           targetMethod = "hasBlockedWrites",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           condition = "org.apache.cassandra.index.json.lifecycle.GapBuildsTest.areWritesBlocked()",
                           action = "return true"),
                   @BMRule(name = "the flushes that the index asks for",
                           targetClass = "org.apache.cassandra.index.json.lifecycle.GapBuilds",
                           targetMethod = "flush",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           condition = "!org.apache.cassandra.index.json.lifecycle.GapBuildsTest.areFlushesAsked()",
                           action = "return") })
public class GapBuildsTest extends CQLTester
{
    static final String APPLY = "apply of a batch";
    static final String END_FLUSH = "end of a flush";
    static final String CHOSEN = "sstables chosen";
    static final String BASE_READ = "read of a base row";
    static final String LOOK = "look for sstables";
    static final String SECOND_LOOK = "second look";
    static final String SYNC_JOURNAL = "sync of a journal";
    private static final String GIVES_UP = "as the shard is under pressure and others wait";
    private static final int ROWS = 300;
    /** Of the keys that only a test writes. */
    private static final int NEW = 10_000;

    @Rule
    public FaultRule faults = new FaultRule();

    private static volatile boolean areWritesBlocked;
    /** The other tests flush the table themselves. */
    private static volatile boolean areFlushesAsked;

    private StorageCompatibilityMode mode;
    private boolean allowCreate;
    private long window;
    private DurationSpec.LongMillisecondsBound interval;
    private JsonIndex index;
    private LiveShards shards;
    private ShardQueue lossy;
    private LiveShards opened;

    @Before
    public void createIndexedRows() throws Throwable
    {
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        allowCreate = settings.allow_create;
        settings.allow_create = true;
        window = settings.build_window_bytes;
        interval = settings.gap_flush_min_interval;
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        getCurrentColumnFamilyStore().disableAutoCompaction();
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
        index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        shards = index.lifecycle().shards();
        lossy = shards.queues().queues().get(0);
        for (int key = 0; key < ROWS; key++)
            write(key, 0);
        flush();
    }

    @After
    public void restore()
    {
        if (opened != null)
            opened.close(1, TimeUnit.MINUTES, true);
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        DatabaseDescriptor.getRawConfig().json_index.allow_create = allowCreate;
        DatabaseDescriptor.getRawConfig().json_index.build_window_bytes = window;
        DatabaseDescriptor.getRawConfig().json_index.gap_flush_min_interval = interval;
        areWritesBlocked = false;
        areFlushesAsked = false;
    }

    /** Called by a rule. */
    public static boolean areFlushesAsked()
    {
        return areFlushesAsked;
    }

    /** Called by a rule. */
    public static boolean areWritesBlocked()
    {
        return areWritesBlocked;
    }

    private static void setInterval(String interval)
    {
        DatabaseDescriptor.getRawConfig().json_index.gap_flush_min_interval =
            new DurationSpec.LongMillisecondsBound(interval);
    }

    private void assertNoFlush(long flushes)
    {
        assertFlushesStay(flushes);
        assertRefused();
    }

    private void assertFlushesStay(long flushes)
    {
        Awaitility.await().during(3, TimeUnit.SECONDS).atMost(1, TimeUnit.MINUTES)
                  .until(() -> shards.gapFlushes() == flushes);
    }

    private void refresh(int key, long epoch)
    {
        TableQueuesAccess.refresh(shards.queues(), getCurrentColumnFamilyStore()
                                                   .decorateKey(Int32Type.instance.decompose(key)), epoch);
    }

    private void awaitApplied()
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> shards.queues().queues().stream().allMatch(queue -> queue.pending() == 0));
    }

    /** While a batch of the build is held: it could end before it looks whether it is stopped. */
    private void stopBuild()
    {
        CompactionManager.instance.stopCompaction("INDEX_MAINTENANCE");
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> shards.builds().progress().isStopped());
    }

    private void refreshShards() throws IOException
    {
        for (ShardQueue queue : shards.queues().queues())
            queue.shard().engine().refresh();
    }

    private Future<?> later(String name, Runnable action)
    {
        FutureTask<?> task = new FutureTask<>(action, null);
        new Thread(task, name).start();
        return task;
    }

    /** @return the lines of the log that say that a slice is served again, while the action runs */
    private static long servedAgain(ThrowingRunnable action) throws Throwable
    {
        return logged(GapBuilds.class, "serves the queries of the slice", action);
    }

    /** @return the lines of the log of the class with the text, while the action runs */
    private static long logged(Class<?> source, String text, ThrowingRunnable action) throws Throwable
    {
        Logger logger = (Logger) LoggerFactory.getLogger(source);
        ListAppender<ILoggingEvent> log = new ListAppender<>();
        log.start();
        logger.addAppender(log);
        try
        {
            action.run();
            // the check that finds the slice served may come after a read does
            Awaitility.await().pollDelay(2, TimeUnit.SECONDS).until(() -> true);
        }
        finally
        {
            logger.detachAppender(log);
        }
        return List.copyOf(log.list).stream().filter(line -> line.getFormattedMessage().contains(text)).count();
    }

    private interface ThrowingRunnable
    {
        void run() throws Throwable;
    }

    private void write(int key, int value) throws Throwable
    {
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", key, "{\"v\":" + value + '}');
    }

    private void delete(int key) throws Throwable
    {
        execute("DELETE FROM %s WHERE k = ?", key);
    }

    /** @return the key of this number, from 0, among those of the shard from the first one on */
    private int key(ShardQueue queue, int from, int number)
    {
        int key = from - 1;
        for (int found = -1; found < number; )
        {
            key++;
            Token token = getCurrentColumnFamilyStore().decorateKey(Int32Type.instance.decompose(key)).getToken();
            if (queue.slice().contains(token))
                found++;
        }
        return key;
    }

    /** The shard drops the writes of the memtable from now on, until its flush. */
    private void giveGap()
    {
        lossy.gap(shards.gapBuilds().currentEpoch());
    }

    /** The shard drops a new row, a new version, which a value of 1 tells, and a deletion. */
    private void dropWrites() throws Throwable
    {
        giveGap();
        write(key(lossy, NEW, 0), 1);
        write(key(lossy, 0, 0), 1);
        delete(key(lossy, 0, 1));
        assertRefused();
    }

    private void assertRefused()
    {
        assertThat(shards.unbuilt().notIndexed()).isEqualTo(UnbuiltRanges.tokensOf(List.of(lossy.slice())));
        assertThat(shards.slicesBeingHealed()).isEqualTo(1);
        assertThat(shards.lossesReason()).contains("writes of the table were dropped")
                                         .contains("The queries of 1 token slices are refused");
        assertThat(index.status().failure()).isNull();
        assertThat(getCurrentColumnFamilyStore().indexManager.isIndexQueryable(index)).isTrue();
    }

    private void awaitServed(LiveShards of)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> of.unbuilt().notIndexed().equals(TokenIntervals.NONE));
    }

    /** Every slice is served, and the shards have what the table has. */
    private void assertServes() throws Throwable
    {
        awaitServed(shards);
        assertRows(shards);
        assertThat(shards.slicesBeingHealed()).isZero();
        assertThat(shards.lossesReason()).isNull();
        assertThat(shards.queues().losses()).isNull();
        assertThat(shards.needsEmptyShards()).isFalse();
        assertThat(index.status().failure()).isNull();
    }

    private void assertRows(LiveShards of) throws Throwable
    {
        long rows = 0;
        for (int value = 0; value < 4; value++)
        {
            long expected = 0;
            for (Object[] row : getRows(execute("SELECT doc FROM %s")))
            {
                if (row[0].equals("{\"v\":" + value + '}'))
                    expected++;
            }
            rows += expected;
            assertThat(LiveShardsTest.count(index, of, "{\"v\":" + value + '}')).as("value " + value)
                                                                                 .isEqualTo(expected);
        }
        assertThat(rows).isEqualTo(execute("SELECT k FROM %s").size());
    }

    /** The slice is served by itself after the flush. No other slice is read, and a start has nothing to build. */
    @Test
    public void testDroppedWritesAreBuilt() throws Throwable
    {
        long truncates = lossy.startedTruncates();
        long read = shards.rowsReadByBuilds();
        write(key(shards.queues().queues().get(1), NEW, 0), 1);
        dropWrites();
        // no build finds them before
        Awaitility.await().during(3, TimeUnit.SECONDS).atMost(1, TimeUnit.MINUTES)
                  .until(() -> !shards.unbuilt().notIndexed().equals(TokenIntervals.NONE));
        assertThat(servedAgain(() -> {
            flush();
            assertServes();
        })).isEqualTo(1);
        assertThat(shards.rowsReadByBuilds() - read).as("the new row, the new version and the deletion").isEqualTo(3);
        assertThat(lossy.startedTruncates()).isEqualTo(truncates);
        assertThat(shards.pending()).isEmpty();

        assertThat(shards.journal().journal().sync(TimeUnit.MINUTES.toNanos(1))).isTrue();
        index.lifecycle().closeShards(false);
        start();
        assertThat(opened.unbuilt().notIndexed()).isEqualTo(TokenIntervals.NONE);
        assertThat(opened.pending()).isEmpty();
        assertRows(opened);
    }

    private void start() throws IOException
    {
        opened = LiveShards.open(getCurrentColumnFamilyStore(), index.lifecycle().view(), index.writes(), true,
                                 reason -> {}, () -> {}, () -> {}, () -> {});
        assertThat(opened.isResumed()).isTrue();
        assertThat(opened.startupRebuilds()).isZero();
        opened.buildPending(getCurrentColumnFamilyStore());
        opened.startBuilds();
    }

    /** The shards got later writes of the keys, or their deletions, before the sstable of the dropped ones is read. */
    @Test
    public void testKeysWrittenAgainBeforeTheBuild() throws Throwable
    {
        shards.builds().hold();
        giveGap();
        for (int number = 0; number < 6; number++)
        {
            int key = key(lossy, 0, number);
            if (number % 2 == 0)
                write(key, 1);
            else
                delete(key);
        }
        flush();
        write(key(lossy, 0, 0), 2);
        write(key(lossy, 0, 1), 2);
        delete(key(lossy, 0, 2));
        delete(key(lossy, 0, 3));
        assertRefused();
        shards.builds().start();
        assertServes();
        flush();
        assertServes();
    }

    /** The slice is refused until the rows of both memtables are built, whichever is flushed when the first ends. */
    @Test
    public void testWritesDroppedOfTwoMemtables() throws Throwable
    {
        dropWrites();
        flush();
        giveGap();
        write(key(lossy, NEW, 1), 2);
        delete(key(lossy, 0, 0));
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> shards.pending().isEmpty());
        Awaitility.await().during(3, TimeUnit.SECONDS).atMost(1, TimeUnit.MINUTES).until(() -> lossy.missesWrites());
        assertRefused();
        flush();
        assertServes();
    }

    @Test
    public void testWritesDroppedDuringTheBuild() throws Throwable
    {
        dropWrites();
        try (Fault apply = FaultPoints.stop(APPLY))
        {
            flush();
            // of the build, as no other write comes
            apply.awaitHit();
            giveGap();
            write(key(lossy, NEW, 1), 2);
        }
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> shards.pending().isEmpty());
        assertRefused();
        flush();
        assertServes();
    }

    /** The sstable stays on disk until its build, with the deletions that the compaction purges. */
    @Test
    public void testSSTableCompactedBeforeItsBuild() throws Throwable
    {
        shards.builds().hold();
        dropWrites();
        flush();
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> !shards.sstableRecords().referenced().isEmpty());
        // from the next second on
        alterTable("ALTER TABLE %s WITH gc_grace_seconds = 0");
        Awaitility.await().pollDelay(2, TimeUnit.SECONDS).until(() -> true);
        compactTable();
        assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(1);
        shards.builds().start();
        assertServes();
        assertThat(shards.sstableRecords().referenced()).isEmpty();
    }

    /** From the next second on, compactions purge the deletions that they read. */
    private void purgeDeletions() throws Throwable
    {
        alterTable("ALTER TABLE %s WITH gc_grace_seconds = 0");
    }

    private void awaitPurgeable()
    {
        long since = FBUtilities.nowInSeconds();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> FBUtilities.nowInSeconds() > since + 1);
    }

    private void writeOlder(int key, int value) throws Throwable
    {
        execute("INSERT INTO %s (k, doc) VALUES (?, ?) USING TIMESTAMP 100", key, "{\"v\":" + value + '}');
    }

    /** The deletion hides the older value from the scan that reads both, and no longer from the table. */
    @Test
    public void testOlderValueWrittenOnceTheDeletionIsPurged() throws Throwable
    {
        purgeDeletions();
        shards.builds().hold();
        giveGap();
        for (int number = 0; number < 3; number++)
            delete(key(lossy, NEW, number));
        flush();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> !shards.builds().held().isEmpty());
        awaitPurgeable();
        compactTable();
        giveGap();
        for (int number = 0; number < 3; number++)
            writeOlder(key(lossy, NEW, number), 3);
        // of the sstable that the table still has alone
        write(key(lossy, NEW, 3), 3);
        flush();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> shards.builds().held().size() == 2);
        try (Fault reads = FaultPoints.delay(BASE_READ, 0))
        {
            shards.builds().start();
            assertServes();
            assertThat(reads.hits()).isEqualTo(3);
        }
        assertThat(LiveShardsTest.count(index, shards, "{\"v\":3}")).isEqualTo(4);
    }

    /** The table has the sstable when the scan starts, and no longer when the shard takes the row. */
    @Test
    public void testCompactionWhileTheScanWaits() throws Throwable
    {
        startUnderPressure();
        try (Fault reads = FaultPoints.delay(BASE_READ, 0))
        {
            // the scan has read its first row
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> {
                Integer percent = shards.builds().progress().percent();
                return percent != null && percent > 0;
            });
            compactTable();
            lossy.setPressureFloor(0);
            assertServes();
            assertThat(reads.hits()).as("the new row, the new version and the deletion").isEqualTo(3);
        }
    }

    /** The builds leave a margin under the mark of the admission, whatever it is. */
    @Test
    public void testLowMarkOfTheAdmission() throws Throwable
    {
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        int mark = settings.admission_high_mark;
        settings.admission_high_mark = 40;
        try
        {
            lossy.setPressureFloor(30);
            assertThat(lossy.takesBuild()).isFalse();
            lossy.setPressureFloor(29);
            assertThat(lossy.takesBuild()).isTrue();
        }
        finally
        {
            settings.admission_high_mark = mark;
        }
    }

    /**
     * A compaction that ran before the older value came purges the deletion once the scan has read both: it did not
     * look at the sstable of the value.
     */
    @Test
    public void testDeletionPurgedByACompactionThatRuns() throws Throwable
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        purgeDeletions();
        shards.builds().hold();
        Set<SSTableReader> before = Set.copyOf(table.getLiveSSTables());
        giveGap();
        delete(key(lossy, NEW, 0));
        // a deletion alone, and a value that is replaced by another one: no compaction makes the table show others
        delete(key(lossy, NEW, 1));
        write(key(lossy, NEW, 2), 1);
        flush();
        List<SSTableReader> deletions = new ArrayList<>(table.getLiveSSTables());
        deletions.removeAll(before);
        awaitPurgeable();
        try (LifecycleTransaction compaction = table.getTracker().tryModify(deletions, OperationType.COMPACTION))
        {
            assertThat(compaction).isNotNull();
            giveGap();
            writeOlder(key(lossy, NEW, 0), 3);
            write(key(lossy, NEW, 2), 2);
            flush();
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> shards.builds().held().size() == 2);
            try (Fault reads = FaultPoints.delay(BASE_READ, 0))
            {
                shards.builds().start();
                awaitServed(shards);
                assertThat(reads.hits()).isEqualTo(1);
            }
            // both were read, and the table still has the deletion
            assertThat(execute("SELECT k FROM %s WHERE k = ?", key(lossy, NEW, 0)).size()).isZero();
            compaction.obsoleteOriginals();
            compaction.prepareToCommit();
            compaction.commit();
        }
        assertThat(execute("SELECT k FROM %s WHERE k = ?", key(lossy, NEW, 0)).size()).isEqualTo(1);
        shards.refreshPlaceholders().get(1, TimeUnit.MINUTES);
        assertServes();
        assertThat(LiveShardsTest.count(index, shards, "{\"v\":3}")).isEqualTo(1);
    }

    /** The table has neither any more when they are built, in whichever order. */
    @Test
    public void testDeletionAndOlderValueCompactedBeforeTheirBuilds() throws Throwable
    {
        purgeDeletions();
        for (int number = 0; number < 6; number++)
        {
            int key = key(lossy, NEW, number);
            write(key, 0);
            flush();
            awaitApplied();
            // one build for each sstable
            lossy.setPressureFloor(ShardQueue.maxBuildPressure());
            giveGap();
            delete(key);
            flush();
            giveGap();
            writeOlder(key, 1);
            flush();
            Awaitility.await().atMost(1, TimeUnit.MINUTES)
                      .until(() -> shards.sstableRecords().referenced().size() >= 2);
            awaitPurgeable();
            compactTable();
            lossy.setPressureFloor(0);
            assertServes();
        }
    }

    private void compactTable()
    {
        // the system tables of the test are those of its own mode
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        compact();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
    }

    /** What is not kept for the build has to be built into empty shards, as the user asks. */
    @Test
    public void testLargeSSTableCompactedBeforeItsBuild() throws Throwable
    {
        DatabaseDescriptor.getRawConfig().json_index.build_window_bytes = 1;
        // or a build has its own reference
        lossy.setPressureFloor(DatabaseDescriptor.getRawConfig().json_index.admission_high_mark);
        dropWrites();
        flush();
        compactTable();
        lossy.setPressureFloor(0);
        Awaitility.await().during(3, TimeUnit.SECONDS).atMost(1, TimeUnit.MINUTES).until(() -> lossy.missesWrites());
        assertRefused();
        assertThat(shards.lossesReason()).contains("nodetool rebuild_index");
        assertThat(shards.needsEmptyShards()).isTrue();
        index.lifecycle().rebuild().get(1, TimeUnit.MINUTES);
        assertServes();
    }

    /**
     * Two writes of the same timestamp leave a placeholder, and the refresh that reads the row is dropped: no row is
     * hidden, so the slice is served, and the placeholder is read again as any other.
     */
    @Test
    public void testDroppedRefreshOfAPlaceholder() throws Throwable
    {
        int key = key(lossy, NEW, 0);
        execute("INSERT INTO %s (k, doc) VALUES (?, ?) USING TIMESTAMP 100", key, "{\"v\":1}");
        awaitApplied();
        long dropped = shards.droppedEntries();
        try (Fault apply = FaultPoints.stop(APPLY))
        {
            execute("INSERT INTO %s (k, doc) VALUES (?, ?) USING TIMESTAMP 100", key, "{\"v\":2}");
            apply.awaitHit();
            lossy.setLiveWaitFloor(25, TimeUnit.SECONDS);
        }
        awaitApplied();
        assertThat(shards.droppedEntries()).isEqualTo(dropped + 1);
        lossy.setLiveWaitFloor(0, TimeUnit.SECONDS);
        assertThat(lossy.missesWrites()).isFalse();
        assertThat(shards.unbuilt().notIndexed()).isEqualTo(TokenIntervals.NONE);
        // the placeholder is visible to its refresh
        refreshShards();
        shards.refreshPlaceholders().get(1, TimeUnit.MINUTES);
        refreshShards();
        assertServes();
    }

    /** The memtable of a failed flush is in no sstable: the slice is refused until the node starts again. */
    @Test
    public void testFailedFlush() throws Throwable
    {
        dropWrites();
        try (Fault end = FaultPoints.fail(END_FLUSH, () -> new IllegalStateException("broken disk")))
        {
            assertThatThrownBy(() -> flush());
        }
        write(key(lossy, NEW, 1), 2);
        flush();
        Awaitility.await().during(3, TimeUnit.SECONDS).atMost(1, TimeUnit.MINUTES).until(() -> lossy.missesWrites());
        assertRefused();
        assertThat(shards.lossesReason()).contains("once their memtable is flushed");
    }

    @Test
    public void testTruncateDuringTheBuild() throws Throwable
    {
        assertThat(servedAgain(this::truncateDuringTheBuild)).isZero();
    }

    private void truncateDuringTheBuild() throws Throwable
    {
        for (boolean isApplying : new boolean[]{ true, false })
        {
            dropWrites();
            if (isApplying)
            {
                Future<?> truncate;
                try (Fault apply = FaultPoints.stop(APPLY))
                {
                    flush();
                    apply.awaitHit();
                    truncate = truncateLater();
                    Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> !lossy.missesWrites());
                }
                truncate.get(1, TimeUnit.MINUTES);
            }
            else
            {
                shards.builds().hold();
                flush();
                truncateLater().get(1, TimeUnit.MINUTES);
                shards.builds().start();
            }
            awaitServed(shards);
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> shards.pending().isEmpty());
            assertServes();
            for (int key = 0; key < 100; key++)
                write(key, 0);
            awaitApplied();
            refreshShards();
            assertServes();
        }
    }

    /** The sstable was chosen before the truncate, and something still reads its files. */
    @Test
    public void testTruncateOnceTheSSTableIsChosen() throws Throwable
    {
        lossy.setPressureFloor(DatabaseDescriptor.getRawConfig().json_index.admission_high_mark);
        dropWrites();
        flush();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> !shards.pending().isEmpty());
        long read = shards.rowsReadByBuilds();
        try (Refs<SSTableReader> ignored = Refs.ref(getCurrentColumnFamilyStore().getLiveSSTables()))
        {
            try (Fault chosen = FaultPoints.stop(CHOSEN))
            {
                chosen.awaitHit();
                lossy.setPressureFloor(0);
                truncateLater().get(1, TimeUnit.MINUTES);
            }
            Awaitility.await().during(3, TimeUnit.SECONDS).atMost(1, TimeUnit.MINUTES)
                      .until(() -> shards.builds().isIdle());
            assertThat(shards.rowsReadByBuilds()).isEqualTo(read);
            assertServes();
        }
    }

    private Future<?> truncateLater()
    {
        return later("truncate", getCurrentColumnFamilyStore()::truncateBlockingWithoutSnapshot);
    }

    /** A stopped build is for the user to ask again, which does not empty the shards. */
    @Test
    public void testStoppedBuild() throws Throwable
    {
        dropWrites();
        try (Fault apply = FaultPoints.stop(APPLY))
        {
            flush();
            apply.awaitHit();
            stopBuild();
        }
        Awaitility.await().during(3, TimeUnit.SECONDS).atMost(1, TimeUnit.MINUTES).until(() -> lossy.missesWrites());
        assertRefused();
        long truncates = lossy.startedTruncates();
        index.lifecycle().rebuild().get(1, TimeUnit.MINUTES);
        assertServes();
        assertThat(lossy.startedTruncates()).isEqualTo(truncates);
    }

    /** The node stops in the middle of the build: the next start goes on with it. */
    @Test
    public void testStartDuringTheBuild() throws Throwable
    {
        dropWrites();
        try (Fault apply = FaultPoints.stop(APPLY))
        {
            flush();
            apply.awaitHit();
            assertThat(shards.journal().journal().sync(TimeUnit.MINUTES.toNanos(1))).isTrue();
            shards.stopBackground();
        }
        index.lifecycle().closeShards(false);
        start();
        assertThat(opened.pending()).isNotEmpty();
        awaitServed(opened);
        assertThat(opened.pending()).isEmpty();
        assertRows(opened);
    }

    /** The table receives an sstable while the slice is built: both end, and neither serves the rows of the other. */
    @Test
    public void testImportDuringTheBuild() throws Throwable
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        shards.builds().hold();
        dropWrites();
        flush();
        Set<SSTableReader> before = Set.copyOf(table.getLiveSSTables());
        ShardQueue other = shards.queues().queues().get(1);
        int imported = key(other, NEW, 5);
        write(imported, 3);
        flush();
        SSTableReader received = null;
        for (SSTableReader sstable : table.getLiveSSTables())
        {
            if (!before.contains(sstable))
                received = sstable;
        }
        SSTableRecords records = shards.sstableRecords();
        records.committing(TimeUUID.Generator.nextTimeUUID(), OperationType.UNKNOWN, StreamOperation.BULK_LOAD,
                           List.of(), List.of(received));
        records.added(List.of(received), false);
        assertThat(shards.unbuilt().incomplete()).isNotEqualTo(TokenIntervals.NONE);
        assertRefused();
        shards.builds().buildSSTables(List.of(received), TableBuilds.Coverage.BY_RANGE);
        records.handedOver(List.of(received));
        shards.builds().start();
        assertServes();
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> shards.unbuilt().incomplete().equals(TokenIntervals.NONE));
        assertServes();
    }

    /** Nothing flushes the table: the index asks for it, once for a memtable and not too often. */
    @Test
    public void testFlushesThatAreAskedFor() throws Throwable
    {
        areFlushesAsked = true;
        dropWrites();
        assertServes();
        assertThat(shards.gapFlushes()).isEqualTo(1);

        giveGap();
        write(key(lossy, NEW, 1), 2);
        assertNoFlush(1);
        setInterval("1ms");
        assertServes();
        assertThat(shards.gapFlushes()).isEqualTo(2);

        // no gap, no flush
        write(key(lossy, NEW, 2), 2);
        Awaitility.await().during(3, TimeUnit.SECONDS).atMost(1, TimeUnit.MINUTES)
                  .until(() -> shards.gapFlushes() == 2);
    }

    /** Not while the shard would drop more, the writes of the node wait for memory, or nothing would be built. */
    @Test
    public void testFlushesThatAreNotAskedFor() throws Throwable
    {
        areFlushesAsked = true;
        lossy.setPressureFloor(DatabaseDescriptor.getRawConfig().json_index.admission_high_mark);
        dropWrites();
        assertNoFlush(0);
        areWritesBlocked = true;
        lossy.setPressureFloor(0);
        assertNoFlush(0);
        shards.builds().hold();
        areWritesBlocked = false;
        assertNoFlush(0);
        shards.builds().start();
        assertServes();
        assertThat(shards.gapFlushes()).isEqualTo(1);
    }

    /** Not while the table is flushed or truncated already, after a stopped build nor for a failed shard. */
    @Test
    public void testNoFlushForNothing() throws Throwable
    {
        areFlushesAsked = true;
        setInterval("1ms");
        Future<?> flush;
        try (Fault end = FaultPoints.stop(END_FLUSH))
        {
            write(NEW, 1);
            flush = later("flush", this::flush);
            end.awaitHit();
            dropWrites();
            assertNoFlush(0);
        }
        flush.get(1, TimeUnit.MINUTES);
        assertServes();
        long flushes = shards.gapFlushes();
        assertThat(flushes).isPositive();

        Future<?> truncate;
        try (Fault apply = FaultPoints.stop(APPLY))
        {
            write(key(lossy, NEW, 1), 1);
            apply.awaitHit();
            long truncates = lossy.startedTruncates();
            truncate = truncateLater();
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> lossy.startedTruncates() > truncates);
            dropWrites();
            assertNoFlush(flushes);
        }
        truncate.get(1, TimeUnit.MINUTES);
        assertServes();
        flushes = shards.gapFlushes();

        areFlushesAsked = false;
        dropWrites();
        try (Fault apply = FaultPoints.stop(APPLY))
        {
            flush();
            apply.awaitHit();
            stopBuild();
        }
        giveGap();
        write(key(lossy, NEW, 2), 1);
        areFlushesAsked = true;
        assertNoFlush(flushes);
        areFlushesAsked = false;
        index.lifecycle().rebuild().get(1, TimeUnit.MINUTES);
        assertServes();

        dropWrites();
        lossy.fail(new IOException("Input/output error"));
        areFlushesAsked = true;
        assertFlushesStay(flushes);
    }

    /**
     * No sstable is given to the builds while the shard would not take its rows, as a build that waits for one shard
     * holds those of the others.
     */
    @Test
    public void testShardUnderPressure() throws Throwable
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        lossy.setPressureFloor(ShardQueue.maxBuildPressure());
        dropWrites();
        flush();
        long read = shards.rowsReadByBuilds();
        Awaitility.await().during(3, TimeUnit.SECONDS).atMost(1, TimeUnit.MINUTES)
                  .until(() -> shards.builds().isIdle());
        Set<SSTableReader> before = Set.copyOf(table.getLiveSSTables());
        write(key(shards.queues().queues().get(1), NEW, 5), 3);
        flush();
        List<SSTableReader> imported = new ArrayList<>(table.getLiveSSTables());
        imported.removeAll(before);
        shards.builds().buildSSTables(imported, TableBuilds.Coverage.BY_RANGE);
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> shards.builds().isIdle());
        assertThat(shards.rowsReadByBuilds()).isEqualTo(read + 1);
        assertRefused();
        lossy.setPressureFloor(ShardQueue.maxBuildPressure() - 1);
        assertServes();
    }

    /** Gives an sstable of one new row of the shard to the builds, as an import does. */
    private void importRow(ShardQueue queue) throws Throwable
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        Set<SSTableReader> before = Set.copyOf(table.getLiveSSTables());
        write(key(queue, NEW, 5), 3);
        flush();
        List<SSTableReader> imported = new ArrayList<>(table.getLiveSSTables());
        imported.removeAll(before);
        shards.builds().buildSSTables(imported, TableBuilds.Coverage.BY_RANGE);
    }

    /** A build that has started when its shard comes under pressure waits for it alone, and ends for another one. */
    @Test
    public void testPressureOnceTheBuildHasStarted() throws Throwable
    {
        shards.builds().setMaxWait(100, TimeUnit.MILLISECONDS);
        startUnderPressure();
        long read = shards.rowsReadByBuilds();
        assertThat(logged(TableBuilds.class, GIVES_UP, () -> {})).isZero();
        assertThat(logged(TableBuilds.class, GIVES_UP, () -> {
            importRow(shards.queues().queues().get(1));
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> shards.rowsReadByBuilds() == read + 1);
        })).isEqualTo(1);
        assertRefused();
        lossy.setPressureFloor(0);
        assertServes();
        assertThat(shards.rowsReadByBuilds()).isEqualTo(read + 4);
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> shards.builds().isIdle());
    }

    /** The build of the dropped writes has started, and its shard takes nothing. */
    private void startUnderPressure() throws Throwable
    {
        shards.builds().hold();
        dropWrites();
        flush();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> !shards.builds().held().isEmpty());
        lossy.setPressureFloor(ShardQueue.maxBuildPressure());
        shards.builds().start();
    }

    /** What a scan leaves of an import is built once the shard takes it: nothing else gives it to the builds. */
    @Test
    public void testPressureOnceTheBuildOfAnImportHasStarted() throws Throwable
    {
        shards.builds().setMaxWait(100, TimeUnit.MILLISECONDS);
        shards.builds().hold();
        importRow(lossy);
        long read = shards.rowsReadByBuilds();
        lossy.setPressureFloor(ShardQueue.maxBuildPressure());
        shards.builds().start();
        importRow(shards.queues().queues().get(1));
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> shards.rowsReadByBuilds() == read + 1);
        assertThat(shards.builds().isIdle()).isFalse();
        lossy.setPressureFloor(0);
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> shards.builds().isIdle());
        assertThat(shards.rowsReadByBuilds()).isEqualTo(read + 2);
        assertServes();
    }

    /** The scans that wait do not hold the threads of the node from the builds of another table. */
    @Test
    public void testPressureOnAsManyShardsAsThreads() throws Throwable
    {
        int threads = DatabaseDescriptor.getRawConfig().json_index.build_threads;
        List<ShardQueue> busy = shards.queues().queues().subList(0, threads);
        shards.builds().setMaxWait(100, TimeUnit.MILLISECONDS);
        shards.builds().hold();
        for (ShardQueue queue : busy)
        {
            queue.gap(shards.gapBuilds().currentEpoch());
            write(key(queue, NEW, 0), 1);
        }
        flush();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> !shards.builds().held().isEmpty());
        for (ShardQueue queue : busy)
            queue.setPressureFloor(ShardQueue.maxBuildPressure());
        shards.builds().start();
        try
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
            write(0, 0);
            createIndexAsync("CREATE CUSTOM INDEX other ON %s (doc) USING 'JsonIndex'");
            JsonIndex other = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("other");
            Awaitility.await().atMost(1, TimeUnit.MINUTES)
                      .until(() -> getCurrentColumnFamilyStore().indexManager.isIndexQueryable(other));
        }
        finally
        {
            for (ShardQueue queue : busy)
                queue.setPressureFloor(0);
        }
        awaitServed(shards);
        assertThat(LiveShardsTest.count(index, shards, "{\"v\":1}")).isEqualTo(threads);
    }

    /** The build of the whole table goes on waiting: it would start again from nothing. */
    @Test
    public void testPressureDuringARebuild() throws Throwable
    {
        shards.builds().setMaxWait(100, TimeUnit.MILLISECONDS);
        lossy.setPressureFloor(ShardQueue.maxBuildPressure());
        Future<?> rebuild = index.lifecycle().rebuild();
        long read = shards.rowsReadByBuilds();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> shards.rowsReadByBuilds() > read);
        assertThat(logged(TableBuilds.class, GIVES_UP, () -> importRow(shards.queues().queues().get(1)))).isZero();
        assertThat(rebuild.isDone()).isFalse();
        lossy.setPressureFloor(0);
        rebuild.get(1, TimeUnit.MINUTES);
        assertServes();
    }

    /** The writes are built although some looks for what to build failed. */
    @Test
    public void testLooksThatFail() throws Throwable
    {
        try (Fault look = FaultPoints.fail(LOOK, () -> new IllegalStateException("broken")))
        {
            dropWrites();
            flush();
            look.awaitHits(3);
            assertRefused();
        }
        assertServes();
    }

    /** The queries are refused anew after a truncate, which ended the first losses, and the log says it. */
    @Test
    public void testWritesDroppedAgainAfterATruncate() throws Throwable
    {
        assertThat(logged(GapBuilds.class, "refuses the queries of the slice", () -> {
            assertThat(logged(GapBuilds.class, "refuses the queries of the slice", this::dropWrites)).isEqualTo(1);
            // no check between the two
            try (Fault chosen = FaultPoints.stop(CHOSEN))
            {
                chosen.awaitHit();
                truncateLater().get(1, TimeUnit.MINUTES);
                dropWrites();
            }
        })).isEqualTo(2);
        flush();
        assertServes();
    }

    /** A write dropped after the first look, and in a flush that has ended, is seen by the second one. */
    @Test
    public void testWriteDroppedBeforeTheSecondLook() throws Throwable
    {
        dropWrites();
        try (Fault second = FaultPoints.stop(SECOND_LOOK))
        {
            flush();
            second.awaitHit();
            shards.builds().hold();
            giveGap();
            write(key(lossy, NEW, 1), 2);
            flush();
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> !lossy.hasGaps());
        }
        Awaitility.await().during(3, TimeUnit.SECONDS).atMost(1, TimeUnit.MINUTES).until(() -> lossy.missesWrites());
        assertRefused();
        shards.builds().start();
        assertServes();
    }

    /** The reason of a later loss counts its own writes. */
    @Test
    public void testReasonOfALaterLoss() throws Throwable
    {
        dropWrites();
        assertThat(shards.lossesReason()).startsWith("3 writes of the table were dropped");
        flush();
        assertServes();
        giveGap();
        write(key(lossy, NEW, 1), 2);
        assertThat(shards.lossesReason()).startsWith("1 writes of the table were dropped");
    }

    /** An sstable is given to the builds once, also while its build runs. */
    @Test
    public void testChecksDuringTheBuild() throws Throwable
    {
        long read = shards.rowsReadByBuilds();
        dropWrites();
        try (Fault apply = FaultPoints.stop(APPLY))
        {
            flush();
            apply.awaitHit();
            // some checks
            Awaitility.await().pollDelay(3, TimeUnit.SECONDS).until(() -> true);
        }
        assertServes();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> shards.builds().isIdle());
        assertThat(shards.rowsReadByBuilds()).isEqualTo(read + 3);
    }

    /**
     * Nothing is given to the builds while that of the whole table is asked for, which reads it too. It ends the losses
     * until its own flush, those of memtables that came after the request included.
     */
    @Test
    public void testRebuildThatWaits() throws Throwable
    {
        long read = shards.rowsReadByBuilds();
        shards.builds().hold();
        Future<?> rebuild = index.lifecycle().rebuild();
        dropWrites();
        flush();
        giveGap();
        write(key(lossy, NEW, 1), 2);
        Awaitility.await().during(3, TimeUnit.SECONDS).atMost(1, TimeUnit.MINUTES).until(() -> !rebuild.isDone());
        assertThat(shards.builds().held()).isEmpty();
        shards.builds().start();
        rebuild.get(1, TimeUnit.MINUTES);
        assertServes();
        assertThat(shards.rowsReadByBuilds() - read).as("the rows, two new ones and one deleted").isEqualTo(ROWS + 2);
    }

    /** The gap comes once the table has the sstable, which is kept for the build from the next check on. */
    @Test
    public void testGapAfterTheFlush() throws Throwable
    {
        shards.builds().hold();
        int key = key(lossy, NEW, 0);
        write(key, 1);
        awaitApplied();
        try (Fault sync = FaultPoints.stop(SYNC_JOURNAL))
        {
            dropAfterTheFlush(key);
        }
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> !shards.sstableRecords().referenced().isEmpty());
        compactTable();
        shards.builds().start();
        assertServes();
    }

    /** The epoch of the memtable does not end before the journal is synced, for which its flush does not wait long. */
    private void dropAfterTheFlush(int key)
    {
        long epoch = shards.gapBuilds().currentEpoch();
        flush();
        assertThat(shards.queues().epochs().hasEnded(epoch)).isFalse();
        lossy.gap(epoch);
        refresh(key, epoch);
        assertRefused();
    }

    /** A flush leaves the shard out, whose gap drops nothing: nothing else tells that its sstable is to be built. */
    @Test
    public void testGapThatDropsNothing() throws Throwable
    {
        write(key(lossy, NEW, 0), 1);
        awaitApplied();
        long epoch = shards.gapBuilds().currentEpoch();
        lossy.notCommitted(epoch);
        lossy.gap(epoch);
        assertThat(lossy.missesWrites()).isFalse();
        long read = shards.rowsReadByBuilds();
        flush();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> shards.rowsReadByBuilds() > read);
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> shards.pending().isEmpty());
        assertServes();
    }

    /**
     * An sstable that waits to be built for one shard has the only deletion of a row of another one, whose pressure
     * kept it from being built there: the build of the table reads it for both.
     */
    @Test
    public void testRebuildOfAnSSTableGivenForOneShard() throws Throwable
    {
        ShardQueue busy = shards.queues().queues().get(1);
        busy.setPressureFloor(ShardQueue.maxBuildPressure());
        shards.builds().hold();
        dropWrites();
        busy.gap(shards.gapBuilds().currentEpoch());
        delete(key(busy, 0, 0));
        flush();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> !shards.builds().held().isEmpty());
        // from the next second on
        alterTable("ALTER TABLE %s WITH gc_grace_seconds = 0");
        Awaitility.await().pollDelay(2, TimeUnit.SECONDS).until(() -> true);
        compactTable();
        Future<?> rebuild = index.lifecycle().rebuild();
        busy.setPressureFloor(0);
        try (Fault apply = FaultPoints.stop(APPLY))
        {
            shards.builds().start();
            apply.awaitHit();
            // no other build comes after it
            shards.builds().hold();
        }
        rebuild.get(1, TimeUnit.MINUTES);
        assertServes();
    }

    /** @return a rebuild whose build has ended, and which waits for a write dropped meanwhile */
    private Future<?> rebuildThatWaitsForALaterBuild() throws Throwable
    {
        Future<?> rebuild;
        int key = key(lossy, NEW, 0);
        write(key, 1);
        awaitApplied();
        long epoch = shards.gapBuilds().currentEpoch();
        try (Fault sync = FaultPoints.stop(SYNC_JOURNAL);
             Fault apply = FaultPoints.stop(APPLY))
        {
            rebuild = index.lifecycle().rebuild();
            apply.awaitHit();
            shards.builds().hold();
            assertThat(shards.queues().epochs().hasEnded(epoch)).isFalse();
            lossy.gap(epoch);
            refresh(key, epoch);
        }
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> !shards.builds().held().isEmpty());
        Awaitility.await().during(3, TimeUnit.SECONDS).atMost(1, TimeUnit.MINUTES).until(() -> !rebuild.isDone());
        return rebuild;
    }

    /** The rebuild fails once the build that it waits for is stopped, as nothing builds the rows any more. */
    @Test
    public void testStopOfTheBuildThatARebuildWaitsFor() throws Throwable
    {
        Future<?> rebuild = rebuildThatWaitsForALaterBuild();
        try (Fault apply = FaultPoints.stop(APPLY))
        {
            shards.builds().start();
            apply.awaitHit();
            stopBuild();
        }
        assertThatThrownBy(() -> rebuild.get(1, TimeUnit.MINUTES)).rootCause()
                                                                 .hasMessageContaining("dropped writes again");
        assertRefused();
    }

    @Test
    public void testCloseWhileARebuildWaits() throws Throwable
    {
        Future<?> rebuild = rebuildThatWaitsForALaterBuild();
        index.lifecycle().closeShards(false);
        assertThatThrownBy(() -> rebuild.get(1, TimeUnit.MINUTES)).rootCause().hasMessageContaining("is closed");
    }

    /** What waits to be built for some shards does not make a small import a build of the whole table. */
    @Test
    public void testSmallImportBesideALargeGap() throws Throwable
    {
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        shards.builds().hold();
        giveGap();
        for (int number = 0; number < 200; number++)
            write(key(lossy, NEW, 0) + number, 1);
        flush();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> !shards.builds().held().isEmpty());
        Set<SSTableReader> before = Set.copyOf(table.getLiveSSTables());
        write(key(shards.queues().queues().get(1), 0, 0), 3);
        flush();
        List<SSTableReader> imported = new ArrayList<>(table.getLiveSSTables());
        imported.removeAll(before);
        settings.build_window_bytes = imported.get(0).onDiskLength() / settings.build_threads + 1;
        shards.builds().buildSSTables(imported, TableBuilds.Coverage.BY_RANGE);
        assertThat(shards.builds().isWholeAsked()).isFalse();
        assertThat(shards.builds().held()).hasSize(2);
        shards.builds().start();
        assertServes();
    }

    /** A failure told by shards that others have replaced since is not that of the index. */
    @Test
    public void testFailureOfTheShardsOfBefore() throws Throwable
    {
        index.lifecycle().shardsToldFailed("the disk of before");
        assertThat(index.status().failure()).isNull();
        lossy.fail(new IOException("Input/output error"));
        index.lifecycle().shardsToldFailed("the disk of before");
        assertThat(index.status().failure()).contains("Input/output error").doesNotContain("the disk of before");
    }

    /** The healthy shards are built, and the failed one holds nothing of them. */
    @Test
    public void testFailedShardBesideTheBuild() throws Throwable
    {
        ShardQueue failed = shards.queues().queues().get(1);
        dropWrites();
        long epoch = shards.gapBuilds().currentEpoch();
        failed.gap(epoch);
        write(key(failed, NEW, 0), 1);
        failed.fail(new IOException("Input/output error"));
        flush();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> !lossy.missesWrites());
        assertThat(shards.unbuilt().notIndexed()).isEqualTo(UnbuiltRanges.tokensOf(List.of(failed.slice())));
        assertThat(shards.builds().progress().isStopped()).isFalse();
    }
}
