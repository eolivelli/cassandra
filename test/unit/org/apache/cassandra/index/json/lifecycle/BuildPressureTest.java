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
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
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
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.builds.BuildRecords;
import org.apache.cassandra.index.json.builds.TableBuilds;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultPointRule;
import org.apache.cassandra.index.json.fault.FaultPoints;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.concurrent.Refs;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The scans of the builds whose shard comes under pressure: when they end for others, where the next build goes on,
 * and what is referenced meanwhile. The builds are not those of the index, whose shards they fill.
 */
@RunWith(BMUnitRunner.class)
@BMRules(rules = { @BMRule(name = "a row given to a shard",
                           targetClass = "org.apache.cassandra.index.json.write.ShardQueue",
                           targetMethod = "placeBuild",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    BuildPressureTest.ROW + "\")"),
                   @BMRule(name = "a scan that gives way",
                           targetClass = "org.apache.cassandra.index.json.builds.TableBuilds$Part",
                           targetMethod = "after",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    BuildPressureTest.GIVE_BACK + "\")") })
public class BuildPressureTest extends CQLTester
{
    static final String ROW = "row given to a shard";
    static final String GIVE_BACK = "a scan gives way";
    private static final String GIVES_WAY = "as the shard is under pressure and others wait";
    private static final String BUILT = "Built the JSON index";

    @Rule
    public FaultRule faults = new FaultRule();

    private final List<TableBuilds> opened = new ArrayList<>();
    /** What {@link #open} recorded of each slice: when the build of the first rows of an sstable began. */
    private final Map<Range<Token>, Map<SSTableId, Long>> recorded = new HashMap<>();

    private StorageCompatibilityMode mode;
    private boolean allowCreate;
    private long window;
    private LiveShards shards;
    private List<ShardQueue> queues;
    private int nextKey;

    @Before
    public void createIndex() throws Throwable
    {
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        allowCreate = settings.allow_create;
        settings.allow_create = true;
        window = settings.build_window_bytes;
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        getCurrentColumnFamilyStore().disableAutoCompaction();
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
        JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        shards = index.lifecycle().shards();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> shards.builds().isIdle());
        queues = shards.queues().queues();
        assertThat(queues.size()).isGreaterThan(1);
    }

    @After
    public void restore()
    {
        press(0, queues);
        opened.forEach(TableBuilds::close);
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        DatabaseDescriptor.getRawConfig().json_index.allow_create = allowCreate;
        DatabaseDescriptor.getRawConfig().json_index.build_window_bytes = window;
    }

    private TableBuilds open()
    {
        BuildRecords records = new BuildRecords()
        {
            private long builds;

            @Override
            public synchronized Begin begin()
            {
                return new Begin(++builds, builds);
            }

            @Override
            public Refs<SSTableReader> referencePending()
            {
                return new Refs<>();
            }

            @Override
            public void built(Range<Token> slice, boolean isWhole, Set<SSTableId> read, Begin begun)
            {
                synchronized (recorded)
                {
                    for (SSTableId id : read)
                        recorded.computeIfAbsent(slice, s -> new HashMap<>()).put(id, begun.sequence);
                }
            }
        };
        JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
        TableBuilds builds = new TableBuilds(getCurrentColumnFamilyStore(), shards.queues(),
                                             index.lifecycle().view().column(), () -> {}, shards.flushes(), records,
                                             false);
        builds.setMaxWait(100, TimeUnit.MILLISECONDS);
        opened.add(builds);
        return builds;
    }

    private static void press(int pressure, Collection<ShardQueue> on)
    {
        for (ShardQueue queue : on)
            queue.setPressureFloor(pressure);
    }

    private static void press(Collection<ShardQueue> on)
    {
        press(ShardQueue.maxBuildPressure(), on);
    }

    private DecoratedKey decorated(int key)
    {
        return getCurrentColumnFamilyStore().decorateKey(Int32Type.instance.decompose(key));
    }

    /** @return new keys of the shard, in the order of a scan */
    private List<Integer> keys(ShardQueue queue, int count)
    {
        List<Integer> keys = new ArrayList<>();
        for (; keys.size() < count; nextKey++)
        {
            if (queue.slice().contains(decorated(nextKey).getToken()))
                keys.add(nextKey);
        }
        keys.sort(Comparator.comparing(this::decorated));
        return keys;
    }

    /** @return an sstable with a row for each key, whose shards take them as writes too */
    private SSTableReader sstable(Collection<Integer> keys) throws Throwable
    {
        Set<SSTableReader> before = Set.copyOf(getCurrentColumnFamilyStore().getLiveSSTables());
        for (int key : keys)
            execute("INSERT INTO %s (k, doc) VALUES (?, '{}')", key);
        flush();
        Set<SSTableReader> added = new HashSet<>(getCurrentColumnFamilyStore().getLiveSSTables());
        added.removeAll(before);
        assertThat(added).hasSize(1);
        return added.iterator().next();
    }

    private static void awaitIdle(TableBuilds builds)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(builds::isIdle);
    }

    private static void awaitRows(TableBuilds builds, long rows)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> builds.rowsRead() == rows);
    }

    /** The lines of the log of the builds. */
    private static final class Log implements AutoCloseable
    {
        private final Logger logger = (Logger) LoggerFactory.getLogger(TableBuilds.class);
        private final ListAppender<ILoggingEvent> lines = new ListAppender<>();

        Log()
        {
            lines.list = Collections.synchronizedList(new ArrayList<>());
            lines.start();
            logger.addAppender(lines);
        }

        long count(String text)
        {
            synchronized (lines.list)
            {
                return lines.list.stream().filter(line -> line.getFormattedMessage().contains(text)).count();
            }
        }

        @Override
        public void close()
        {
            logger.detachAppender(lines);
        }
    }

    /** Leaves one thread to the builds, the others being held by builds of whole slices, which never give way. */
    private void takeAllThreadsButOne()
    {
        ShardQueue first = queues.get(0);
        press(List.of(first));
        int threads = DatabaseDescriptor.getRawConfig().json_index.build_threads;
        for (int i = 1; i < threads; i++)
        {
            TableBuilds builds = open();
            builds.buildSlices(List.of(first));
            // its scan has read the row that the shard does not take
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> {
                Integer percent = builds.progress().percent();
                return percent != null && percent > 0;
            });
        }
    }

    /**
     * A build whose shards are all under pressure waits for them, although some of its scans wait for a thread, and
     * ends the scan that has the thread once one of those would go on.
     */
    @Test
    public void testScansOfTheSameBuild() throws Throwable
    {
        List<Integer> all = new ArrayList<>();
        for (ShardQueue queue : queues)
            all.addAll(keys(queue, 1));
        SSTableReader sstable = sstable(all);
        takeAllThreadsButOne();
        press(queues);
        TableBuilds builds = open();
        try (Log log = new Log())
        {
            builds.buildSSTables(Refs.ref(List.of(sstable)), new HashSet<>(queues));
            Awaitility.await().during(2, TimeUnit.SECONDS).atMost(1, TimeUnit.MINUTES)
                      .until(() -> log.count(GIVES_WAY) == 0 && log.count(BUILT) == 0);
            assertThat(builds.rowsRead()).isZero();
            press(0, List.of(queues.get(queues.size() - 1)));
            awaitRows(builds, 1);
            // it has ended before all its rows, and the next one waits for what is left
            Awaitility.await().during(2, TimeUnit.SECONDS).atMost(1, TimeUnit.MINUTES)
                      .until(() -> log.count(BUILT) == 0);
            assertThat(log.count(GIVES_WAY)).isLessThanOrEqualTo(queues.size());
            assertThat(builds.isIdle()).isFalse();
            press(0, queues);
            awaitIdle(builds);
        }
        assertThat(builds.rowsRead()).isEqualTo(queues.size());
    }

    /** What waits for the same shard as the scan would not be built once it ended. */
    @Test
    public void testOthersOfTheSameShard() throws Throwable
    {
        ShardQueue busy = queues.get(0);
        press(List.of(busy));
        TableBuilds builds = open();
        try (Log log = new Log())
        {
            for (int i = 0; i < 2; i++)
                builds.buildSSTables(Refs.ref(List.of(sstable(keys(busy, 1)))), Set.of(busy));
            Awaitility.await().during(2, TimeUnit.SECONDS).atMost(1, TimeUnit.MINUTES)
                      .until(() -> log.count(GIVES_WAY) == 0);
        }
        press(0, queues);
        awaitIdle(builds);
        assertThat(builds.rowsRead()).isEqualTo(2);
    }

    /**
     * The next build goes on with the row that the shard did not take, and reads what has come since from its start.
     * What the shard comes to lack once the first build began is not recorded as built by the second one.
     */
    @Test
    public void testNextBuildGoesOn() throws Throwable
    {
        for (int i = 0; i < 2; i++)
        {
            // each has another part of the ring: the first one starts at the minimum token, the other one ends there
            ShardQueue busy = queues.get(i);
            ShardQueue other = queues.get(1 - i);
            recorded.clear();
            List<Integer> keys = keys(busy, 6);
            // the first one in the order of the scan comes later
            SSTableReader large = sstable(keys.subList(1, 6));
            SSTableReader late = sstable(List.of(keys.get(0), keys(other, 1).get(0)));
            TableBuilds builds = open();
            try (Fault row = FaultPoints.stop(ROW))
            {
                builds.buildSSTables(List.of(large), TableBuilds.Coverage.AWAITED);
                row.awaitHit();
                press(List.of(busy));
            }
            awaitRows(builds, 1);
            for (int build = 1; build <= 2; build++)
            {
                try (Log log = new Log())
                {
                    builds.buildSSTables(build == 1 ? List.of(late) : List.of(sstable(keys(other, 1))),
                                         TableBuilds.Coverage.BY_RANGE);
                    awaitRows(builds, 1 + build);
                    assertThat(log.count(GIVES_WAY)).isEqualTo(1);
                }
                // of the sstable that the queries wait for
                assertThat(builds.isDone()).isFalse();
            }
            press(0, List.of(busy));
            awaitIdle(builds);
            assertThat(builds.isDone()).isTrue();
            assertThat(builds.rowsRead()).isEqualTo(8);
            assertThat(recorded.get(busy.slice())).containsEntry(large.descriptor.id, 1L)
                                                  .containsEntry(late.descriptor.id, 2L);
            assertThat(recorded.get(other.slice())).containsEntry(late.descriptor.id, 2L);
        }
    }

    /**
     * The sstables received that wait for some shards count once each, whichever scans gave them back: over the limit
     * the whole table is built.
     */
    @Test
    public void testLimitOfWhatIsReferenced() throws Throwable
    {
        press(queues);
        TableBuilds builds = open();
        int received = 0;
        while (!builds.isWholeAsked())
        {
            List<Integer> keys = new ArrayList<>();
            for (ShardQueue queue : queues)
                keys.addAll(keys(queue, 1));
            SSTableReader sstable = sstable(keys);
            if (received == 0)
                DatabaseDescriptor.getRawConfig().json_index.build_window_bytes =
                    9 * sstable.onDiskLength() / 2 / DatabaseDescriptor.getRawConfig().json_index.build_threads;
            assertThat(++received).isLessThan(8);
            try (Log log = new Log())
            {
                builds.buildSSTables(List.of(sstable), TableBuilds.Coverage.BY_RANGE);
                if (received > 1)
                    Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> log.count(GIVES_WAY) == queues.size());
            }
        }
        // over four and a half of them
        assertThat(received).isEqualTo(5);
        press(0, queues);
        awaitIdle(builds);
        assertThat(builds.rowsRead()).isEqualTo((long) received * queues.size());
    }

    /** What the last start left to build, and what a shard dropped, is kept however large it is. */
    @Test
    public void testWhatIsReferencedWithoutLimit() throws Throwable
    {
        ShardQueue busy = queues.get(0);
        press(List.of(busy));
        SSTableReader left = sstable(keys(busy, 1));
        SSTableReader dropped = sstable(keys(busy, 1));
        SSTableReader other = sstable(keys(queues.get(1), 1));
        DatabaseDescriptor.getRawConfig().json_index.build_window_bytes = 1;
        TableBuilds builds = open();
        builds.hold();
        builds.buildSSTablesLeft(List.of(left), TableBuilds.Coverage.BY_RANGE);
        builds.buildSSTables(Refs.ref(List.of(dropped)), Set.of(busy));
        builds.start();
        try (Log log = new Log())
        {
            builds.buildSSTables(Refs.ref(List.of(other)), Set.of(queues.get(1)));
            awaitRows(builds, 1);
            assertThat(log.count(GIVES_WAY)).isEqualTo(1);
        }
        assertThat(builds.isWholeAsked()).isFalse();
        press(0, queues);
        awaitIdle(builds);
        assertThat(builds.rowsRead()).isEqualTo(3);
    }

    /** Its rows are truncated ones: nothing builds what the scan gives back. */
    @Test
    public void testTruncateWhileAScanGivesWay() throws Throwable
    {
        ShardQueue busy = queues.get(0);
        press(List.of(busy));
        TableBuilds builds = open();
        builds.buildSSTables(List.of(sstable(keys(busy, 1))), TableBuilds.Coverage.AWAITED);
        SSTableReader other = sstable(keys(queues.get(1), 1));
        try (Fault giveBack = FaultPoints.stop(GIVE_BACK))
        {
            builds.buildSSTables(List.of(other), TableBuilds.Coverage.AWAITED);
            giveBack.awaitHit();
            builds.truncate();
        }
        press(0, queues);
        awaitIdle(builds);
        assertThat(builds.isDone()).isTrue();
        assertThat(builds.held()).isEmpty();
        assertThat(builds.rowsRead()).isZero();
    }
}
