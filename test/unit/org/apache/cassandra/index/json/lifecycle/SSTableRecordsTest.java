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
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.DurationSpec;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Splitter;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.builds.UnbuiltRanges;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultPointRule;
import org.apache.cassandra.index.json.fault.FaultPoints;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.index.json.journal.Checkpoint;
import org.apache.cassandra.index.json.journal.CodedValue;
import org.apache.cassandra.index.json.journal.JournalRecord;
import org.apache.cassandra.index.json.journal.JournalState;
import org.apache.cassandra.index.json.journal.KnownSSTable;
import org.apache.cassandra.index.json.journal.PendingEntry;
import org.apache.cassandra.index.json.journal.Target;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.util.PathUtils;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.notifications.SSTableListChangedNotification;
import org.apache.cassandra.schema.CompactionParams;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;
import org.awaitility.Awaitility;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What the journal of an index records of the sstables that its table gets and loses other than by a flush, and which
 * of those that are pending stay readable.
 */
@RunWith(BMUnitRunner.class)
@BMRules(rules = {
@BMRule(name = "a sync of a journal",
        targetClass = "org.apache.cassandra.index.json.journal.JournalCopy",
        targetMethod = "sync",
        targetLocation = "AT INVOKE force" + FaultPointRule.COMPILE,
        action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" + SSTableRecordsTest.SYNC_JOURNAL +
                 "\")"),
@BMRule(name = "the search of the ranges where an sstable has keys",
        targetClass = "org.apache.cassandra.index.json.lifecycle.ReceivedSSTables",
        targetMethod = "piecesWithKeys",
        targetLocation = FaultPointRule.AT_ENTRY,
        action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" + SSTableRecordsTest.FIND_RANGES +
                 "\")") })
public class SSTableRecordsTest extends CQLTester
{
    static final String SYNC_JOURNAL = "sync of a journal";
    static final String FIND_RANGES = "search of ranges with keys";

    private static final Target GENERATION = Target.generation(IndexJournal.FIRST_GENERATION);

    /** Of an sstable, enough for the estimates of the keys, whose unit is an interval of the index summary. */
    private static final int INTERVAL = 128;

    @Rule
    public FaultRule faults = new FaultRule();

    private StorageCompatibilityMode mode;
    private boolean allowCreate;
    private DurationSpec.LongMillisecondsBound flushWaitTimeout;
    private int importPercent;
    private int repairPercent;
    private long window;
    private int nextKey;

    @Before
    public void configure()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        JsonIndexOptions options = options();
        allowCreate = options.allow_create;
        flushWaitTimeout = options.flush_wait_timeout;
        importPercent = options.large_import_percent;
        repairPercent = options.large_repair_percent;
        window = options.build_window_bytes;
        options.allow_create = true;
    }

    @After
    public void restore()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        JsonIndexOptions options = options();
        options.allow_create = allowCreate;
        options.flush_wait_timeout = flushWaitTimeout;
        options.large_import_percent = importPercent;
        options.large_repair_percent = repairPercent;
        options.build_window_bytes = window;
    }

    private static JsonIndexOptions options()
    {
        return DatabaseDescriptor.getRawConfig().json_index;
    }

    private void createDocuments()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        getCurrentColumnFamilyStore().disableAutoCompaction();
    }

    private LiveShards createIndex() throws Exception
    {
        String name = "docs_" + currentTable();
        createIndexAsync("CREATE CUSTOM INDEX " + name + " ON %s (doc) USING 'JsonIndex'");
        JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(name);
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        LiveShards shards = index.lifecycle().shards();
        // what is received stays pending: see BuildRecordsTest for what the builds record
        shards.builds().close();
        return shards;
    }

    private SSTableReader flushKeys(int keys) throws Throwable
    {
        for (int i = 0; i < keys; i++, nextKey++)
            writeNextKey();
        return flushed();
    }

    /**
     * @param first the number of keys of a token up to 0
     * @param second the number of the others
     */
    private SSTableReader flushKeys(int first, int second) throws Throwable
    {
        int leftInFirst = first;
        int leftInSecond = second;
        for (; leftInFirst > 0 || leftInSecond > 0; nextKey++)
        {
            if (isNextKeyInFirst() ? leftInFirst-- > 0 : leftInSecond-- > 0)
                writeNextKey();
        }
        return flushed();
    }

    private boolean isNextKeyInFirst()
    {
        return DatabaseDescriptor.getPartitioner().getToken(Int32Type.instance.decompose(nextKey)).getLongValue() <= 0;
    }

    private void writeNextKey() throws Throwable
    {
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", nextKey, "{\"a\":" + nextKey + '}');
    }

    /** @return the sstable of a flush of the current table */
    private SSTableReader flushed()
    {
        Set<SSTableReader> before = getCurrentColumnFamilyStore().getLiveSSTables();
        flush();
        Set<SSTableReader> flushed = new HashSet<>(getCurrentColumnFamilyStore().getLiveSSTables());
        flushed.removeAll(before);
        assertThat(flushed).hasSize(1);
        return flushed.iterator().next();
    }

    /**
     * Creates another table, which becomes the current one.
     *
     * @return the sstable that the table gets by an import of so many new keys
     */
    private SSTableReader importKeys(ColumnFamilyStore table, int keys) throws Throwable
    {
        Set<SSTableReader> before = table.getLiveSSTables();
        Path temp = Files.createTempDirectory("json-index-import");
        PathUtils.deleteRecursiveOnExit(temp);
        // the importer takes the keyspace and the table from the two last directories of the path
        Path copy = Files.createDirectories(temp.resolve(KEYSPACE).resolve(table.name));
        createDocuments();
        SSTableReader written = flushKeys(keys);
        for (Component component : written.components())
        {
            Path file = written.descriptor.fileFor(component).toPath();
            Files.copy(file, copy.resolve(file.getFileName()));
        }
        assertThat(table.importNewSSTables(Set.of(copy.toString()), false, false, false, false, false, false, false))
            .isEmpty();
        Set<SSTableReader> imported = new HashSet<>(table.getLiveSSTables());
        imported.removeAll(before);
        assertThat(imported).hasSize(1);
        return imported.iterator().next();
    }

    private void compact(ColumnFamilyStore table) throws Exception
    {
        rewrite(() -> {
            table.forceMajorCompaction();
            return null;
        });
        assertThat(table.getLiveSSTables()).hasSize(1);
    }

    private void rewrite(Callable<?> rewrite) throws Exception
    {
        // the history of the compactions has the columns of the mode that the node started with
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        rewrite.call();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
    }

    private static Checkpoint state(LiveShards shards)
    {
        return shards.journal().journal().read(JournalState::checkpoint);
    }

    private static Set<String> known(LiveShards shards)
    {
        Set<String> ids = new TreeSet<>();
        for (KnownSSTable sstable : state(shards).known())
            ids.add(sstable.id().toString());
        return ids;
    }

    private static Set<String> live(ColumnFamilyStore table)
    {
        Set<String> ids = new TreeSet<>();
        for (SSTableReader sstable : table.getLiveSSTables())
            ids.add(sstable.descriptor.id.toString());
        return ids;
    }

    /** @return the cause and the report of each pending sstable */
    private static Map<String, String> sources(LiveShards shards)
    {
        return sources(shards.pending());
    }

    private static Map<String, String> sources(List<PendingEntry> pending)
    {
        Map<String, String> sources = new TreeMap<>();
        for (PendingEntry entry : pending)
        {
            if (entry.source() != null)
                sources.put(entry.source().toString(), entry.cause().known() + " " + entry.report().known());
        }
        return sources;
    }

    /** @return the ranges to check, by cause and report */
    private static Map<String, List<Range<Token>>> toCheck(LiveShards shards)
    {
        return toCheck(shards.pending());
    }

    private static Map<String, List<Range<Token>>> toCheck(List<PendingEntry> pending)
    {
        Map<String, List<Range<Token>>> ranges = new TreeMap<>();
        for (PendingEntry entry : pending)
        {
            if (entry.mode() != null && entry.mode().is(PendingEntry.Mode.CHECKED))
                ranges.put(entry.cause().known() + " " + entry.report().known(), entry.ranges());
        }
        return ranges;
    }

    private static String id(SSTableReader sstable)
    {
        return sstable.descriptor.id.toString();
    }

    private static List<Range<Token>> wholeOf(SSTableReader sstable)
    {
        return List.of(new Range<>(sstable.getFirst().getToken().prevValidToken(), sstable.getLast().getToken()));
    }

    /** Records that the index has the rows that the table has now, whole, as a build does. */
    private static void recordBuilt(LiveShards shards, ColumnFamilyStore table)
    {
        List<SSTableId> read = new ArrayList<>();
        for (SSTableReader sstable : table.getLiveSSTables())
            read.add(sstable.descriptor.id);
        Token minimum = table.getPartitioner().getMinimumToken();
        for (JournalRecord.BuiltKind kind : JournalRecord.BuiltKind.values())
            shards.journal().journal().append(state -> new JournalRecord.Built(
                CodedValue.of(kind), GENERATION, List.of(new Range<>(minimum, minimum)), read,
                state.lastSequence() + 1));
        assertThat(shards.pending()).isEmpty();
    }

    private static void awaitDeletion(SSTableReader sstable)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> !sstable.descriptor.fileFor(Components.DATA).exists());
    }

    /** Asserts that the index lacks every row, by a truncate. */
    private static void assertTruncated(LiveShards shards)
    {
        Token minimum = DatabaseDescriptor.getPartitioner().getMinimumToken();
        List<List<Range<Token>>> ranges = new ArrayList<>();
        for (PendingEntry entry : shards.pending())
        {
            if (!entry.cause().is(PendingEntry.Cause.TRUNCATE))
                continue;
            assertThat(entry.source()).isNull();
            assertThat(entry.mode().is(PendingEntry.Mode.PLAIN)).isTrue();
            assertThat(entry.report().is(PendingEntry.Report.NOT_INDEXED)).isTrue();
            ranges.add(entry.ranges());
        }
        assertThat(ranges).containsExactly(List.of(new Range<>(minimum, minimum)));
    }

    /** @return the state that a start reads after a crash now, with these sstables */
    private static JournalState afterCrash(LiveShards shards, SSTableReader... live)
    {
        JournalState state = new JournalState(state(shards),
                                              shards.journal().journal().read(JournalState::lastSequence));
        Set<SSTableId> ids = new HashSet<>();
        for (SSTableReader sstable : live)
            ids.add(sstable.descriptor.id);
        state.resolve(ids);
        assertThat(state.checkpoint().openTransactions()).isEmpty();
        assertThat(state.checkpoint().known()).extracting(KnownSSTable::id).containsExactlyInAnyOrderElementsOf(ids);
        return state;
    }

    /**
     * A compaction, and a garbage collection with a transaction for each sstable, make the new sstables known and the
     * old ones forgotten; nothing becomes pending.
     */
    @Test
    public void testRewrites() throws Throwable
    {
        createDocuments();
        LiveShards shards = createIndex();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        for (int i = 0; i < 3; i++)
            flushKeys(10);
        int pending = state(shards).pending().size();
        Set<String> before = live(table);
        rewrite(() -> table.garbageCollect(CompactionParams.TombstoneOption.ROW, 1));
        assertThat(live(table)).hasSize(3).doesNotContainAnyElementsOf(before);
        assertThat(known(shards)).isEqualTo(live(table));
        compact(table);
        assertThat(known(shards)).isEqualTo(live(table));
        assertThat(state(shards).openTransactions()).isEmpty();
        assertThat(state(shards).pending()).hasSize(pending);
    }

    /**
     * An abort forgets the new sstables and keeps the old ones. The tracker tells first that the old ones are back,
     * which is not taken for a commit.
     */
    @Test
    public void testAbortedRewrite() throws Throwable
    {
        createDocuments();
        LiveShards shards = createIndex();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        List<SSTableReader> inputs = List.of(flushKeys(10), flushKeys(10));
        createDocuments();
        List<SSTableReader> outputs = List.of(flushKeys(10));

        SSTableRecords records = shards.sstableRecords();
        TimeUUID transaction = TimeUUID.Generator.nextTimeUUID();
        records.committing(transaction, OperationType.COMPACTION, null, inputs, outputs);
        assertThat(known(shards)).contains(id(outputs.get(0))).containsAll(live(table));
        records.changed(new SSTableListChangedNotification(inputs, outputs, OperationType.COMPACTION,
                                                           Optional.of(transaction)));
        assertThat(state(shards).openTransactions()).hasSize(1);
        records.aborted(TimeUUID.Generator.nextTimeUUID());
        assertThat(state(shards).openTransactions()).hasSize(1);
        records.aborted(transaction);
        assertThat(state(shards).openTransactions()).isEmpty();
        assertThat(known(shards)).isEqualTo(live(table));
    }

    /**
     * An sstable received is pending where it has keys before the table has it. One of few keys is incomplete, until the
     * ones that are pending together pass the limit: then all of them are not indexed.
     */
    @Test
    public void testImportsAddUp() throws Throwable
    {
        createDocuments();
        LiveShards shards = createIndex();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        flushKeys(8 * INTERVAL);
        // one import is 11% of the keys, two are 20% and three 27%
        options().large_import_percent = 22;
        Set<String> imported = new TreeSet<>();
        for (int i = 1; i <= 4; i++)
        {
            SSTableReader sstable = importKeys(table, INTERVAL);
            imported.add(id(sstable));
            Map<String, String> sources = sources(shards);
            assertThat(sources.keySet()).isEqualTo(imported);
            assertThat(new TreeSet<>(sources.values())).containsExactly(i <= 2 ? "IMPORT INCOMPLETE"
                                                                               : "IMPORT NOT_INDEXED");
        }
        assertThat(known(shards)).isEqualTo(live(table));
        assertThat(state(shards).openTransactions()).isEmpty();
        for (PendingEntry entry : shards.pending())
        {
            for (SSTableReader sstable : table.getLiveSSTables())
            {
                if (sstable.descriptor.id.equals(entry.source()))
                    assertThat(entry.ranges()).allMatch(range -> range.intersects(sstable.getBounds()));
            }
        }
        assertThat(toCheck(shards)).isEmpty();
    }

    /**
     * A small pending sstable stays readable, and pending, once it is compacted away; a larger one becomes ranges to
     * check, with its cause and its report.
     */
    @Test
    public void testCompactionOfPendingSSTables() throws Throwable
    {
        for (boolean isSmall : new boolean[]{ true, false })
        {
            createDocuments();
            LiveShards shards = createIndex();
            ColumnFamilyStore table = getCurrentColumnFamilyStore();
            flushKeys(10);
            options().build_window_bytes = isSmall ? window : 1;
            SSTableReader imported = importKeys(table, 10);
            assertThat(sources(shards)).containsExactly(Map.entry(id(imported), "IMPORT NOT_INDEXED"));
            Set<SSTableId> referenced = shards.sstableRecords().referenced();
            assertThat(referenced).isEqualTo(isSmall ? Set.of(imported.descriptor.id) : Set.of());
            List<Range<Token>> pending = new ArrayList<>();
            for (PendingEntry entry : shards.pending())
            {
                if (entry.source() != null)
                    pending.addAll(entry.ranges());
            }

            compact(table);
            assertThat(known(shards)).isEqualTo(live(table));
            if (isSmall)
            {
                assertThat(sources(shards)).containsOnlyKeys(id(imported));
                assertThat(toCheck(shards)).isEmpty();
                assertThat(imported.descriptor.fileFor(Components.DATA).exists()).isTrue();
                assertThat(imported.selfRef().globalCount()).isPositive();
                List<SSTableId> read = List.of(imported.descriptor.id);
                shards.journal().journal().append(state -> new JournalRecord.Built(
                    CodedValue.of(JournalRecord.BuiltKind.SOURCE_SCAN), GENERATION, wholeOf(imported), read,
                    state.lastSequence() + 1));
                assertThat(sources(shards)).isEmpty();
                // the next change of the table releases it
                shards.sstableRecords().added(List.of(), true);
                assertThat(shards.sstableRecords().referenced()).isEmpty();
                awaitDeletion(imported);
            }
            else
            {
                assertThat(sources(shards)).isEmpty();
                assertThat(toCheck(shards)).containsExactly(Map.entry("IMPORT NOT_INDEXED", pending));
            }
            shards.sstableRecords().close();
            assertThat(shards.sstableRecords().referenced()).isEmpty();
        }
    }

    /**
     * Sstables removed without a rewrite leave ranges to check, from their first to their last token, and are no longer
     * referenced. A truncate leaves none.
     */
    @Test
    public void testDrops() throws Throwable
    {
        createDocuments();
        LiveShards shards = createIndex();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        SSTableReader dropped = flushKeys(10);
        SSTableReader kept = flushKeys(10);
        List<Range<Token>> ranges = wholeOf(dropped);
        table.discardSSTables(table.getLiveSSTables(), sstable -> sstable.equals(dropped),
                              OperationType.SSTABLE_DISCARD);
        assertThat(live(table)).containsExactly(id(kept));
        assertThat(known(shards)).isEqualTo(live(table));
        assertThat(state(shards).openTransactions()).isEmpty();
        assertThat(toCheck(shards)).containsExactly(Map.entry("RECONCILE INCOMPLETE", ranges));

        SSTableReader imported = importKeys(table, 10);
        assertThat(shards.sstableRecords().referenced()).containsExactly(imported.descriptor.id);
        table.truncateBlocking();
        // the shards were emptied and the table is found without a row: there is nothing to check either
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> shards.pending().isEmpty());
        assertThat(live(table)).isEmpty();
        assertThat(known(shards)).isEmpty();
        assertThat(state(shards).openTransactions()).isEmpty();
        assertThat(shards.sstableRecords().referenced()).isEmpty();
        assertThat(shards.pending()).isEmpty();
    }

    /**
     * A drop that fails puts the sstables back: they stay known, and their ranges are checked.
     */
    @Test
    public void testFailedDrop() throws Throwable
    {
        createDocuments();
        LiveShards shards = createIndex();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        SSTableReader sstable = flushKeys(10);
        TimeUUID transaction = TimeUUID.Generator.nextTimeUUID();
        shards.sstableRecords().committing(transaction, OperationType.REMOVE_UNREADEABLE, null, List.of(sstable),
                                           List.of());
        shards.sstableRecords().aborted(transaction);
        assertThat(known(shards)).isEqualTo(live(table)).hasSize(1);
        assertThat(state(shards).openTransactions()).isEmpty();
        assertThat(toCheck(shards)).containsExactly(Map.entry("RECONCILE INCOMPLETE", wholeOf(sstable)));
    }

    /**
     * The sstables of a stream are pending from its hook on, by its operation; an abort forgets them. Without its hook
     * they are recorded, as those of an import, once the table has them.
     */
    @Test
    public void testStreams() throws Throwable
    {
        createDocuments();
        LiveShards shards = createIndex();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        flushKeys(8 * INTERVAL);
        createDocuments();
        SSTableReader received = flushKeys(INTERVAL);
        SSTableRecords records = shards.sstableRecords();
        for (int percent : new int[]{ 5, 20 })
        {
            options().large_repair_percent = percent;
            TimeUUID transaction = TimeUUID.Generator.nextTimeUUID();
            records.committing(transaction, OperationType.STREAM, StreamOperation.REPAIR, List.of(),
                               List.of(received));
            assertThat(sources(shards)).containsExactly(Map.entry(id(received), percent == 5
                                                                                ? "REPAIR NOT_INDEXED"
                                                                                : "REPAIR INCOMPLETE"));
            assertThat(records.referenced()).isEmpty();
            records.aborted(transaction);
            assertThat(sources(shards)).isEmpty();
            assertThat(known(shards)).doesNotContain(id(received));
            assertThat(state(shards).openTransactions()).isEmpty();
        }
        // the index is not told of these
        table.getTracker().addInitialSSTables(List.of(received));
        records.added(List.of(received), false);
        assertThat(sources(shards)).containsExactly(Map.entry(id(received), "IMPORT NOT_INDEXED"));
        assertThat(state(shards).openTransactions()).isEmpty();
        assertThat(records.referenced()).containsExactly(received.descriptor.id);
        table.getTracker().removeUnsafe(Set.of(received));
    }

    /**
     * An sstable whose ranges with keys cannot be read is pending from its first to its last token, and stays readable
     * when it is compacted.
     */
    @Test
    public void testImportWhoseRangesCannotBeRead() throws Throwable
    {
        createDocuments();
        LiveShards shards = createIndex();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        flushKeys(100 * INTERVAL);
        recordBuilt(shards, table);
        SSTableReader imported;
        options().large_import_percent = 50;
        try (Fault search = FaultPoints.fail(FIND_RANGES, () -> new FSReadError(new IOException("injected"), "index")))
        {
            imported = importKeys(table, 10);
        }
        assertThat(sources(shards)).containsExactly(Map.entry(id(imported), "IMPORT NOT_INDEXED"));
        assertThat(shards.pending()).extracting(PendingEntry::ranges).containsExactly(wholeOf(imported));
        assertThat(known(shards)).isEqualTo(live(table));
        compact(table);
        assertThat(known(shards)).isEqualTo(live(table));
        assertThat(sources(shards)).containsOnlyKeys(id(imported));
    }

    /**
     * A rewrite of an sstable that the journal does not know leaves its range to check: its output would pass for one
     * whose rows are in the index.
     */
    @Test
    public void testRewriteOfAnUnknownSSTable() throws Throwable
    {
        createDocuments();
        LiveShards shards = createIndex();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        SSTableReader flushed = flushKeys(10);
        recordBuilt(shards, table);
        createDocuments();
        SSTableReader unknown = flushKeys(10);
        SSTableReader output = flushKeys(10);
        shards.sstableRecords().committing(TimeUUID.Generator.nextTimeUUID(), OperationType.COMPACTION, null,
                                           List.of(flushed, unknown), List.of(output));
        assertThat(shards.pending()).hasSize(1);
        assertThat(toCheck(shards)).containsExactly(Map.entry("RECONCILE NOT_INDEXED", wholeOf(unknown)));
        assertThat(known(shards)).contains(id(output)).doesNotContain(id(unknown));
    }

    /**
     * An sstable that is compacted before the index hears that the table has it is not recorded as one of the table. It
     * stays pending, for the cause that its hook recorded, while it can be read, and leaves a range to check else.
     */
    @Test
    public void testSSTableCompactedBeforeItsNotification() throws Throwable
    {
        for (boolean isReferenced : new boolean[]{ true, false })
        {
            options().build_window_bytes = isReferenced ? window : 1;
            createDocuments();
            LiveShards shards = createIndex();
            recordBuilt(shards, getCurrentColumnFamilyStore());
            createDocuments();
            SSTableReader received = flushKeys(10);
            SSTableReader output = flushKeys(10);
            SSTableRecords records = shards.sstableRecords();
            records.committing(TimeUUID.Generator.nextTimeUUID(), OperationType.STREAM, StreamOperation.DECOMMISSION,
                               List.of(), List.of(received));
            TimeUUID compaction = TimeUUID.Generator.nextTimeUUID();
            records.committing(compaction, OperationType.COMPACTION, null, List.of(received), List.of(output));
            records.changed(new SSTableListChangedNotification(List.of(output), List.of(received),
                                                               OperationType.COMPACTION, Optional.of(compaction)));
            records.added(List.of(received), false);
            // until the builds have it
            assertThat(sources(shards)).containsExactly(Map.entry(id(received), "OWNERSHIP_CHANGE NOT_INDEXED"));
            assertThat(shards.pending()).hasSize(1);
            records.handedOver(List.of(received));
            assertThat(known(shards)).containsExactly(id(output));
            assertThat(shards.pending()).hasSize(1);
            if (isReferenced)
            {
                assertThat(sources(shards)).containsExactly(Map.entry(id(received), "OWNERSHIP_CHANGE NOT_INDEXED"));
                assertThat(records.referenced()).containsExactly(received.descriptor.id);
            }
            else
            {
                assertThat(sources(shards)).isEmpty();
                assertThat(records.referenced()).isEmpty();
                assertThat(toCheck(shards)).containsOnlyKeys("OWNERSHIP_CHANGE NOT_INDEXED");
                assertThat(toCheck(shards).values()).allMatch(ranges -> Range.normalize(ranges)
                                                                             .equals(wholeOf(received)));
            }
            assertThat(shards.unbuilt().notIndexed()).isEqualTo(UnbuiltRanges.tokensOf(wholeOf(received)));
        }
    }

    /** The builds may read the whole table before they are said to have an sstable, for which they were asked to. */
    @Test
    public void testBuildOfTheTableBeforeTheHandOver() throws Throwable
    {
        options().build_window_bytes = 1;
        createDocuments();
        LiveShards shards = createIndex();
        recordBuilt(shards, getCurrentColumnFamilyStore());
        createDocuments();
        SSTableReader received = flushKeys(10);
        SSTableReader output = flushKeys(10);
        SSTableRecords records = shards.sstableRecords();
        records.committing(TimeUUID.Generator.nextTimeUUID(), OperationType.STREAM, StreamOperation.DECOMMISSION,
                           List.of(), List.of(received));
        TimeUUID compaction = TimeUUID.Generator.nextTimeUUID();
        records.committing(compaction, OperationType.COMPACTION, null, List.of(received), List.of(output));
        records.changed(new SSTableListChangedNotification(List.of(output), List.of(received),
                                                           OperationType.COMPACTION, Optional.of(compaction)));
        records.added(List.of(received), false);
        Token minimum = received.getPartitioner().getMinimumToken();
        records.built(new Range<>(minimum, minimum), true, Set.of(output.descriptor.id), records.begin());
        records.handedOver(List.of(received));
        assertThat(sources(shards)).isEmpty();
        assertThat(shards.unbuilt().notIndexed()).isEqualTo(TokenIntervals.NONE);
    }

    /** An sstable that a start gives to the builds, and that they have built, counts as referenced no more. */
    @Test
    public void testSSTablesThatAStartFinds() throws Throwable
    {
        options().build_window_bytes = 1;
        createDocuments();
        LiveShards shards = createIndex();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        SSTableReader first = flushKeys(10);
        SSTableReader second = flushKeys(10);
        recordBuilt(shards, table);
        TimeUUID drop = TimeUUID.Generator.nextTimeUUID();
        shards.journal().journal().append(new JournalRecord.Drop(drop, List.of(first.descriptor.id,
                                                                               second.descriptor.id), List.of()));
        shards.journal().journal().endTransaction(drop, true, Set.of());
        assertThat(known(shards)).isEmpty();
        shards.buildPending(table);
        assertThat(sources(shards)).containsOnlyKeys(id(first), id(second));
        assertThat(shards.sstableRecords().arriving()).isEmpty();
    }

    /** What the queries find is made again only when the pending rows change. */
    @Test
    public void testReportIsKept() throws Throwable
    {
        createDocuments();
        LiveShards shards = createIndex();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        createDocuments();
        SSTableReader received = flushKeys(10);
        SSTableRecords records = shards.sstableRecords();
        records.committing(TimeUUID.Generator.nextTimeUUID(), OperationType.STREAM, StreamOperation.DECOMMISSION,
                           List.of(), List.of(received));
        TokenIntervals reported = shards.unbuilt().notIndexed();
        assertThat(reported).isEqualTo(UnbuiltRanges.tokensOf(wholeOf(received)));
        records.added(List.of(received), false);
        records.handedOver(List.of(received));
        assertThat(shards.unbuilt().notIndexed()).isSameAs(reported);
        // a flush and a compaction of other sstables
        for (int i = 0; i < 2; i++)
        {
            executeFormattedQuery("INSERT INTO " + KEYSPACE + '.' + table.name + " (k, doc) VALUES (" + i + ", '{}')");
            table.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        }
        compact(table);
        assertThat(shards.unbuilt().notIndexed()).isSameAs(reported);
    }

    /** What comes after the close is not said to be recorded. */
    @Test
    public void testNothingIsRecordedAfterTheClose() throws Throwable
    {
        createDocuments();
        SSTableRecords records = createIndex().sstableRecords();
        SSTableReader received = flushKeys(10);
        assertThat(records.committing(TimeUUID.Generator.nextTimeUUID(), OperationType.STREAM,
                                      StreamOperation.DECOMMISSION, List.of(), List.of(received))).isTrue();
        records.close();
        assertThat(records.committing(TimeUUID.Generator.nextTimeUUID(), OperationType.STREAM,
                                      StreamOperation.DECOMMISSION, List.of(), List.of(received))).isFalse();
    }

    /**
     * A truncate empties the index, also of the rows that the table keeps: the whole ring is not indexed from the
     * record of the dropped sstables on, and also when it drops none.
     */
    @Test
    public void testTruncateThatKeepsRows() throws Throwable
    {
        createDocuments();
        LiveShards shards = createIndex();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        SSTableReader dropped = flushKeys(10);
        SSTableReader kept = flushKeys(10);
        recordBuilt(shards, table);
        table.discardSSTables(table.getLiveSSTables(), sstable -> sstable.equals(dropped),
                              OperationType.TRUNCATE_TABLE);
        assertTruncated(shards);
        assertThat(known(shards)).containsExactly(id(kept));
        assertThat(toCheck(shards)).isEmpty();

        recordBuilt(shards, table);
        table.indexManager.truncateAllIndexesBlocking(Clock.Global.currentTimeMillis());
        assertTruncated(shards);
        assertThat(known(shards)).containsExactly(id(kept));
    }

    /**
     * A truncate releases also the pending sstables that a compaction had replaced: their rows are truncated.
     */
    @Test
    public void testTruncateAfterTheCompactionOfAPendingSSTable() throws Throwable
    {
        createDocuments();
        LiveShards shards = createIndex();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        flushKeys(10);
        SSTableReader imported = importKeys(table, 10);
        compact(table);
        assertThat(shards.sstableRecords().referenced()).containsExactly(imported.descriptor.id);
        table.truncateBlocking();
        assertThat(shards.sstableRecords().referenced()).isEmpty();
        assertThat(sources(shards)).isEmpty();
        assertThat(known(shards)).isEmpty();
        awaitDeletion(imported);
    }

    /**
     * A truncate waits for its record only for a part of its time: a journal that does not answer leaves it enough to
     * empty the shards.
     */
    @Test
    public void testTruncateDoesNotWaitForAStuckJournal() throws Throwable
    {
        createDocuments();
        LiveShards shards = createIndex();
        flushKeys(10);
        options().flush_wait_timeout = new DurationSpec.LongMillisecondsBound("60s");
        try (Fault sync = FaultPoints.stop(SYNC_JOURNAL))
        {
            getCurrentColumnFamilyStore().indexManager.truncateAllIndexesBlocking(Clock.Global.currentTimeMillis());
            sync.awaitHit();
            assertThat(shards.queues().failure()).isNull();
        }
        assertTruncated(shards);
    }

    /**
     * What a start finds when the node stops between a record and the end of its transaction, committed or not.
     */
    @Test
    public void testCrashAfterARecord() throws Throwable
    {
        createDocuments();
        LiveShards shards = createIndex();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        SSTableReader first = flushKeys(10);
        SSTableReader second = flushKeys(10);
        recordBuilt(shards, table);
        createDocuments();
        SSTableReader added = flushKeys(10);
        SSTableRecords records = shards.sstableRecords();

        TimeUUID transaction = TimeUUID.Generator.nextTimeUUID();
        records.committing(transaction, OperationType.STREAM, StreamOperation.DECOMMISSION, List.of(),
                           List.of(added));
        List<PendingEntry> pending = afterCrash(shards, first, second, added).pendingOf(GENERATION);
        assertThat(sources(pending)).containsExactly(Map.entry(id(added), "OWNERSHIP_CHANGE NOT_INDEXED"));
        assertThat(toCheck(pending)).isEmpty();
        pending = afterCrash(shards, first, second).pendingOf(GENERATION);
        assertThat(sources(pending)).isEmpty();
        assertThat(toCheck(pending)).containsExactly(Map.entry("OWNERSHIP_CHANGE NOT_INDEXED", wholeOf(added)));
        records.aborted(transaction);

        transaction = TimeUUID.Generator.nextTimeUUID();
        records.committing(transaction, OperationType.COMPACTION, null, List.of(first, second), List.of(added));
        assertThat(afterCrash(shards, added).pendingOf(GENERATION)).isEmpty();
        assertThat(afterCrash(shards, first, second).pendingOf(GENERATION)).isEmpty();
        records.aborted(transaction);

        transaction = TimeUUID.Generator.nextTimeUUID();
        records.committing(transaction, OperationType.REMOVE_UNREADEABLE, null, List.of(first), List.of());
        for (SSTableReader[] live : new SSTableReader[][]{ { second }, { first, second } })
        {
            pending = afterCrash(shards, live).pendingOf(GENERATION);
            assertThat(sources(pending)).isEmpty();
            assertThat(toCheck(pending)).containsExactly(Map.entry("RECONCILE INCOMPLETE", wholeOf(first)));
        }
    }

    /**
     * Every operation of the streams says how its sstables are reported.
     */
    @Test
    public void testEveryStreamOperationIsListed()
    {
        assertThat(ReceivedSSTables.STREAMS.keySet()).containsExactlyInAnyOrder(StreamOperation.values());
        assertThat(ReceivedSSTables.kindOf(null)).isEqualTo(ReceivedSSTables.Kind.IMPORT);
    }

    /**
     * The ranges of an sstable are the pieces that the bounds of the local ranges cut the ring into and where it has a
     * key, cut to its first and last token.
     */
    @Test
    public void testRangesWithKeys() throws Throwable
    {
        createDocuments();
        SSTableReader sstable = flushKeys(300);
        List<Token> tokens = new ArrayList<>();
        for (int key = nextKey - 300; key < nextKey; key++)
            tokens.add(sstable.getPartitioner().getToken(Int32Type.instance.decompose(key)));
        long seed = System.nanoTime();
        Random random = new Random(seed);
        Token minimum = sstable.getPartitioner().getMinimumToken();
        for (int run = 0; run < 100; run++)
        {
            List<Splitter.WeightedRange> local = new ArrayList<>();
            TreeSet<Token> bounds = new TreeSet<>();
            int count = random.nextInt(run + 1);
            while (bounds.size() < 2 * count)
                // the token of a key too, which ends its piece
                bounds.add(random.nextInt(4) == 0 ? tokens.get(random.nextInt(tokens.size()))
                                                  : sstable.getPartitioner().getRandomToken(random));
            List<Token> sorted = new ArrayList<>(bounds);
            for (int i = 0; i < sorted.size(); i += 2)
                local.add(new Splitter.WeightedRange(1, new Range<>(sorted.get(i), sorted.get(i + 1))));
            List<Range<Token>> pieces = ReceivedSSTables.pieces(local, minimum);
            assertThat(pieces).hasSize(2 * count + 1);

            List<Range<Token>> expected = new ArrayList<>();
            for (Range<Token> piece : pieces)
            {
                if (tokens.stream().anyMatch(piece::contains))
                    expected.add(piece);
            }
            List<Range<Token>> found = ReceivedSSTables.piecesWithKeys(sstable, pieces, () -> false);
            assertThat(found).as("seed %s", seed).isEqualTo(expected);
            List<Range<Token>> cut = ReceivedSSTables.cut(sstable, found);
            assertThat(cut.get(0).left).isEqualTo(sstable.getFirst().getToken().prevValidToken());
            assertThat(cut.get(cut.size() - 1).right).isEqualTo(sstable.getLast().getToken());
            List<TokenIntervals.Interval> reported = UnbuiltRanges.tokensOf(cut).intervals();
            assertThat(reported.get(0).first()).isEqualTo(sstable.getFirst().getToken().getLongValue());
            assertThat(reported.get(reported.size() - 1).last()).isEqualTo(sstable.getLast().getToken()
                                                                                  .getLongValue());
            for (Token token : tokens)
                assertThat(cut).as("seed %s", seed).anyMatch(range -> range.contains(token));
        }
    }

    /**
     * The tokens reported for an sstable include its first and its last one, also when they are in the same local range
     * as that range wraps around the ring, and none of a local range where it has no key.
     */
    @Test
    public void testReportedTokensInALocalRangeThatWraps() throws Throwable
    {
        createDocuments();
        LiveShards shards = createIndex();
        createDocuments();
        SSTableReader received = flushKeys(100);
        long[] tokens = new long[100];
        for (int i = 0; i < tokens.length; i++)
            tokens[i] = received.getPartitioner().getToken(Int32Type.instance.decompose(nextKey - 1 - i))
                                .getLongValue();
        Arrays.sort(tokens);
        // the local ranges are the tokens between two keys, without a key, and those around them
        List<Token> bounds = List.of(new LongToken(tokens[49]), new LongToken(tokens[50] - 1));
        TokenMetadata ring = StorageService.instance.getTokenMetadata();
        InetAddressAndPort node = FBUtilities.getBroadcastAddressAndPort();
        assertThat(ring.isMember(node)).isFalse();
        ring.updateNormalTokens(bounds, node);
        TimeUUID transaction = TimeUUID.Generator.nextTimeUUID();
        try
        {
            shards.sstableRecords().committing(transaction, OperationType.STREAM, StreamOperation.DECOMMISSION,
                                               List.of(), List.of(received));
        }
        finally
        {
            ring.removeEndpoint(node);
        }
        assertThat(shards.unbuilt().notIndexed())
        .isEqualTo(TokenIntervals.of(List.of(new TokenIntervals.Interval(tokens[0], tokens[49]),
                                             new TokenIntervals.Interval(tokens[50], tokens[99]))));
        shards.sstableRecords().aborted(transaction);
        assertThat(shards.unbuilt().notIndexed()).isEqualTo(TokenIntervals.NONE);
    }

    /** The tokens of a shard that dropped writes are not taken for those of a stream that comes meanwhile. */
    @Test
    public void testStreamWhileAShardMissesWrites() throws Throwable
    {
        createDocuments();
        LiveShards shards = createIndex();
        createDocuments();
        SSTableReader received = flushKeys(100);
        Token minimum = received.getPartitioner().getMinimumToken();
        Range<Token> ring = new Range<>(minimum, minimum);
        shards.sstableRecords().reported().setLossy(ring, true);
        TimeUUID transaction = TimeUUID.Generator.nextTimeUUID();
        shards.sstableRecords().committing(transaction, OperationType.STREAM, StreamOperation.DECOMMISSION, List.of(),
                                           List.of(received));
        assertThat(shards.unbuilt().notIndexed()).isEqualTo(TokenIntervals.ALL);

        shards.sstableRecords().reported().setLossy(ring, false);
        TokenIntervals.Interval ofStream = new TokenIntervals.Interval(received.getFirst().getToken().getLongValue(),
                                                                       received.getLast().getToken().getLongValue());
        assertThat(shards.unbuilt().notIndexed()).isEqualTo(TokenIntervals.of(List.of(ofStream)));
        shards.sstableRecords().aborted(transaction);
        assertThat(shards.unbuilt().notIndexed()).isEqualTo(TokenIntervals.NONE);
    }

    /**
     * The search of the ranges with keys gives up when its time is over, and the count of the keys then takes them for
     * many. A single row counts as one, although the estimates count whole intervals of the partition index.
     */
    @Test
    public void testSizeOfReceivedSSTables() throws Throwable
    {
        createDocuments();
        SSTableReader large = flushKeys(8 * INTERVAL);
        SSTableReader one = flushKeys(1);
        Token minimum = one.getPartitioner().getMinimumToken();
        List<Range<Token>> ring = List.of(new Range<>(minimum, minimum));
        assertThat(ReceivedSSTables.piecesWithKeys(one, ring, () -> false)).isEqualTo(ring);
        assertThat(ReceivedSSTables.large(ring, pending(ring, one), List.of(large), 1, () -> false)).isEmpty();
        assertThat(ReceivedSSTables.large(ring, pending(ring, large), List.of(one), 1, () -> false)).isEqualTo(ring);

        assertThat(ReceivedSSTables.piecesWithKeys(one, ring, () -> true)).isNull();
        assertThat(ReceivedSSTables.large(ring, pending(ring, one), List.of(large), 1, () -> true)).isEqualTo(ring);
    }

    /**
     * With many local ranges a single key can be more than the percentage of those of its piece: it is not many keys.
     * All the keys of the table are, however few a piece has.
     */
    @Test
    public void testFewKeysInAPiece() throws Throwable
    {
        createDocuments();
        SSTableReader table = flushKeys(8 * INTERVAL);
        SSTableReader one = flushKeys(1);
        Token token = one.getFirst().getToken();
        Token minimum = token.minValue();
        // the token of the key alone
        List<Range<Token>> pieces = List.of(new Range<>(minimum, token.prevValidToken()),
                                            new Range<>(token.prevValidToken(), token), new Range<>(token, minimum));
        List<Range<Token>> withKey = pieces.subList(1, 2);
        assertThat(ReceivedSSTables.piecesWithKeys(one, pieces, () -> false)).isEqualTo(withKey);
        assertThat(ReceivedSSTables.large(withKey, pending(pieces, one), List.of(table), 1, () -> false)).isEmpty();
        assertThat(ReceivedSSTables.large(withKey, pending(pieces, one), List.of(), 1, () -> false)).isEqualTo(withKey);
        assertThat(ReceivedSSTables.large(pieces, pending(pieces, table), List.of(one), 1, () -> false))
        .containsExactly(pieces.get(0), pieces.get(2));
    }

    /**
     * A few large partitions make the estimate of the keys of the small ones far too low with the sstables that have it
     * from the size of the partitions: they are many all the same.
     */
    @Test
    public void testManyKeysBesideLargePartitions() throws Throwable
    {
        SSTableFormat<?, ?> selected = DatabaseDescriptor.getSelectedSSTableFormat();
        try
        {
            for (SSTableFormat<?, ?> format : DatabaseDescriptor.getSSTableFormats().values())
            {
                DatabaseDescriptor.setSelectedSSTableFormat(format);
                createDocuments();
                SSTableReader table = flushKeys(0, 9 * INTERVAL * 8);
                createDocuments();
                SSTableReader few = flushWithLargePartitions((int) ReceivedSSTables.FEW_KEYS);
                createDocuments();
                SSTableReader many = flushWithLargePartitions((int) ReceivedSSTables.FEW_KEYS + 1);
                assertThat(many.descriptor.getFormat()).isEqualTo(format);
                Token minimum = table.getPartitioner().getMinimumToken();
                List<Range<Token>> ring = List.of(new Range<>(minimum, new LongToken(0)),
                                                  new Range<>(new LongToken(0), minimum));
                List<Range<Token>> first = ring.subList(0, 1);
                assertThat(ReceivedSSTables.large(first, pending(ring, few), List.of(table), 40, () -> false))
                .as(format.name()).isEmpty();
                assertThat(ReceivedSSTables.large(first, pending(ring, many), List.of(table), 40, () -> false))
                .as(format.name()).isEqualTo(first);
                // the keys of two sstables count together
                assertThat(ReceivedSSTables.large(first, pending(ring, few, many), List.of(table), 40, () -> false))
                .as(format.name()).isEqualTo(first);
            }
        }
        finally
        {
            DatabaseDescriptor.setSelectedSSTableFormat(selected);
        }
    }

    /**
     * @param first the number of keys of a token up to 0
     * @return an sstable that has 20 large partitions of a token above 0 too
     */
    private SSTableReader flushWithLargePartitions(int first) throws Throwable
    {
        for (int left = first; left > 0; nextKey++)
        {
            if (!isNextKeyInFirst())
                continue;
            writeNextKey();
            left--;
        }
        String large = "{\"a\":\"" + "x".repeat(100_000) + "\"}";
        for (int left = 20; left > 0; nextKey++)
        {
            if (isNextKeyInFirst())
                continue;
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", nextKey, large);
            left--;
        }
        return flushed();
    }

    /**
     * The rows that a table lacks in a piece are many, and so are all those of it, although the sstable that has them
     * is mostly made of the large partitions of another piece.
     */
    @Test
    public void testPercentageBesideLargePartitions() throws Throwable
    {
        SSTableFormat<?, ?> selected = DatabaseDescriptor.getSelectedSSTableFormat();
        try
        {
            for (SSTableFormat<?, ?> format : DatabaseDescriptor.getSSTableFormats().values())
            {
                DatabaseDescriptor.setSelectedSSTableFormat(format);
                createDocuments();
                SSTableReader table = flushKeys(3500, 100);
                createDocuments();
                SSTableReader many = flushWithLargePartitions(3000);
                Token minimum = table.getPartitioner().getMinimumToken();
                List<Range<Token>> ring = List.of(new Range<>(minimum, new LongToken(0)),
                                                  new Range<>(new LongToken(0), minimum));
                List<Range<Token>> first = ring.subList(0, 1);
                assertThat(ReceivedSSTables.large(first, pending(ring, many), List.of(table), 10, () -> false))
                .as(format.name()).isEqualTo(first);
            }
        }
        finally
        {
            DatabaseDescriptor.setSelectedSSTableFormat(selected);
        }
    }

    /** The keys of an sstable that has a few ranges far from each other are shared out among these, not the ring. */
    @Test
    public void testKeysInAFewRanges() throws Throwable
    {
        SSTableFormat<?, ?> selected = DatabaseDescriptor.getSelectedSSTableFormat();
        try
        {
            DatabaseDescriptor.setSelectedSSTableFormat(DatabaseDescriptor.getSSTableFormats().get("bti"));
            createDocuments();
            SSTableReader table = flushKeys(600);
            // a hundredth of the ring at each end, whose rows are small in the first one and large in the other
            long width = Long.MAX_VALUE / 50;
            LongToken left = new LongToken(Long.MIN_VALUE + width);
            LongToken right = new LongToken(Long.MAX_VALUE - width);
            createDocuments();
            String large = "{\"a\":\"" + "x".repeat(100_000) + "\"}";
            for (int inLeft = 0, inRight = 0; inLeft < 100 || inRight < 20; nextKey++)
            {
                Token token = DatabaseDescriptor.getPartitioner().getToken(Int32Type.instance.decompose(nextKey));
                if (token.compareTo(left) <= 0 && inLeft++ < 100)
                    writeNextKey();
                else if (token.compareTo(right) > 0 && inRight++ < 20)
                    execute("INSERT INTO %s (k, doc) VALUES (?, ?)", nextKey, large);
            }
            SSTableReader received = flushed();
            Token minimum = left.minValue();
            List<Range<Token>> ring = List.of(new Range<>(minimum, left), new Range<>(left, right),
                                              new Range<>(right, minimum));
            // 17% of the keys of the table, and nearly all those of the first range
            assertThat(ReceivedSSTables.large(ring.subList(0, 1), pending(ring, received), List.of(table), 15,
                                              () -> false)).isEqualTo(ring.subList(0, 1));
        }
        finally
        {
            DatabaseDescriptor.setSelectedSSTableFormat(selected);
        }
    }

    private static List<ReceivedSSTables.Pending> pending(List<Range<Token>> ring, SSTableReader... sstables)
    {
        List<ReceivedSSTables.Pending> pending = new ArrayList<>();
        for (SSTableReader sstable : sstables)
        {
            List<Range<Token>> withKeys = ReceivedSSTables.piecesWithKeys(sstable, ring, () -> false);
            pending.add(new ReceivedSSTables.Pending(sstable, ReceivedSSTables.cut(sstable, withKeys)));
        }
        return pending;
    }

    /** The pieces that were counted before the time was over keep their answer; the others are not indexed. */
    @Test
    public void testTimeOverDuringTheCount() throws Throwable
    {
        createDocuments();
        SSTableReader table = flushKeys(8 * INTERVAL, 8 * INTERVAL);
        SSTableReader small = flushKeys(1, 1);
        Token minimum = table.getPartitioner().getMinimumToken();
        List<Range<Token>> pieces = List.of(new Range<>(minimum, new LongToken(0)),
                                            new Range<>(new LongToken(0), minimum));
        int[] calls = new int[1];
        assertThat(ReceivedSSTables.large(pieces, pending(pieces, small), List.of(table), 1, () -> {
            calls[0]++;
            return false;
        })).isEmpty();
        int inEach = calls[0] / 2;
        assertThat(inEach).isPositive();
        calls[0] = 0;
        assertThat(ReceivedSSTables.large(pieces, pending(pieces, small), List.of(table), 1, () -> ++calls[0] > inEach))
        .isEqualTo(pieces.subList(1, 2));
    }

    /**
     * Pieces that an earlier import was counted in while the imports were many in the table already keep their report
     * when the time is over. When only the new one makes them many, nothing was known of them.
     */
    @Test
    public void testTimeOverBeforeThePiecesOfEarlierImports() throws Throwable
    {
        createDocuments();
        SSTableReader table = flushKeys(8 * INTERVAL, 8 * INTERVAL);
        SSTableReader first = flushKeys(INTERVAL, 0);
        SSTableReader second = flushKeys(0, INTERVAL);
        Token minimum = table.getPartitioner().getMinimumToken();
        List<Range<Token>> pieces = List.of(new Range<>(minimum, new LongToken(0)),
                                            new Range<>(new LongToken(0), minimum));
        List<Range<Token>> ofFirst = pieces.subList(0, 1);
        List<ReceivedSSTables.Pending> earlier = pending(pieces, first);
        List<ReceivedSSTables.Pending> both = pending(pieces, first, second);
        List<SSTableReader> others = List.of(table);
        // the first one is 5.9% of the keys of the table and 11% of its piece, both are 11% of the table
        assertThat(ReceivedSSTables.largeWithoutNewKeys(ofFirst, earlier, both, others, 5, () -> true)).isEmpty();
        assertThat(ReceivedSSTables.largeWithoutNewKeys(ofFirst, earlier, both, others, 5, () -> false))
        .isEqualTo(ofFirst);
        assertThat(ReceivedSSTables.largeWithoutNewKeys(ofFirst, earlier, both, others, 8, () -> true))
        .isEqualTo(ofFirst);
        assertThat(ReceivedSSTables.largeWithoutNewKeys(ofFirst, earlier, both, others, 20, () -> true)).isEmpty();
    }

    /**
     * The imports that are many together in one local range are not indexed there, and incomplete in the other one,
     * where a later import does not count them.
     */
    @Test
    public void testReportOfEachPiece() throws Throwable
    {
        int few = 10;
        int many = (int) ReceivedSSTables.FEW_KEYS + INTERVAL;
        createDocuments();
        LiveShards shards = createIndex();
        flushKeys(2 * many, 2 * many);
        List<SSTableReader> imports = new ArrayList<>();
        createDocuments();
        imports.add(flushKeys(many, few));
        imports.add(flushKeys(many, few));
        imports.add(flushKeys(few, 0));
        imports.add(flushKeys(0, few));
        options().large_import_percent = 40;

        TokenMetadata ring = StorageService.instance.getTokenMetadata();
        InetAddressAndPort node = FBUtilities.getBroadcastAddressAndPort();
        assertThat(ring.isMember(node)).isFalse();
        ring.updateNormalTokens(List.of(new LongToken(0)), node);
        try
        {
            // in the first range one is 33% of the keys, two are 50%; of the whole table two are 34%
            String incomplete = "IMPORT INCOMPLETE";
            String notIndexed = "IMPORT NOT_INDEXED";
            commit(shards, imports.get(0));
            assertThat(reports(shards, imports.get(0))).isEqualTo(Map.of("first", incomplete, "second", incomplete));
            commit(shards, imports.get(1));
            for (SSTableReader sstable : imports.subList(0, 2))
                assertThat(reports(shards, sstable)).isEqualTo(Map.of("first", notIndexed, "second", incomplete));
            commit(shards, imports.get(2));
            assertThat(reports(shards, imports.get(2))).isEqualTo(Map.of("first", notIndexed));
            commit(shards, imports.get(3));
            assertThat(reports(shards, imports.get(3))).isEqualTo(Map.of("second", incomplete));
            for (SSTableReader sstable : imports.subList(0, 2))
                assertThat(reports(shards, sstable)).isEqualTo(Map.of("first", notIndexed, "second", incomplete));
        }
        finally
        {
            ring.removeEndpoint(node);
        }
    }

    /**
     * Few keys are no longer few once a later import, of keys of another range, makes the imports large in the whole
     * table.
     */
    @Test
    public void testLaterImportMakesTheImportsLarge() throws Throwable
    {
        createDocuments();
        LiveShards shards = createIndex();
        flushKeys(0, 900);
        createDocuments();
        // all the keys of the first range, 9% of the table; then 24% of it
        SSTableReader first = flushKeys(90, 0);
        createDocuments();
        SSTableReader second = flushKeys(0, 200);
        options().large_import_percent = 10;

        TokenMetadata ring = StorageService.instance.getTokenMetadata();
        InetAddressAndPort node = FBUtilities.getBroadcastAddressAndPort();
        ring.updateNormalTokens(List.of(new LongToken(0)), node);
        try
        {
            commit(shards, first);
            assertThat(reports(shards, first)).isEqualTo(Map.of("first", "IMPORT INCOMPLETE"));
            commit(shards, second);
            assertThat(reports(shards, second)).isEqualTo(Map.of("second", "IMPORT NOT_INDEXED"));
            assertThat(reports(shards, first)).isEqualTo(Map.of("first", "IMPORT NOT_INDEXED"));
        }
        finally
        {
            ring.removeEndpoint(node);
        }
    }

    /** The keys of an import count with those of the next also when a compaction has replaced its sstable. */
    @Test
    public void testImportsAddUpAfterACompaction() throws Throwable
    {
        for (boolean isCompacted : new boolean[]{ false, true })
        {
            createDocuments();
            LiveShards shards = createIndex();
            ColumnFamilyStore table = getCurrentColumnFamilyStore();
            flushKeys(8 * INTERVAL);
            // too large to stay referenced
            options().build_window_bytes = 1;
            // one import is 11% of the keys, two are 20%
            options().large_import_percent = 16;
            SSTableReader first = importKeys(table, INTERVAL);
            assertThat(sources(shards)).containsExactly(Map.entry(id(first), "IMPORT INCOMPLETE"));
            if (isCompacted)
            {
                compact(table);
                assertThat(toCheck(shards)).containsOnlyKeys("IMPORT INCOMPLETE");
            }
            SSTableReader second = importKeys(table, INTERVAL);
            assertThat(sources(shards)).containsEntry(id(second), "IMPORT NOT_INDEXED");
            assertThat(toCheck(shards).keySet()).isEqualTo(isCompacted ? Set.of("IMPORT NOT_INDEXED") : Set.of());
        }
    }

    /** An import that is only to be checked, as a compaction took its sstable, counts after a restart too. */
    @Test
    public void testImportsAddUpAfterARestart() throws Throwable
    {
        createDocuments();
        SSTableReader second = flushKeys(INTERVAL);
        createDocuments();
        LiveShards shards = createIndex();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        flushKeys(8 * INTERVAL);
        options().build_window_bytes = 1;
        // each import is 11% of the keys at most, and two are 20%
        options().large_import_percent = 16;
        importKeys(table, INTERVAL);
        compact(table);
        assertThat(sources(shards)).isEmpty();
        assertThat(toCheck(shards)).containsOnlyKeys("IMPORT INCOMPLETE");

        SSTableRecords restarted = new SSTableRecords(table, shards.journal().journal(), new Unrecorded(() -> {}));
        assertThat(restarted.committing(TimeUUID.Generator.nextTimeUUID(), OperationType.UNKNOWN, null, List.of(),
                                        List.of(second))).isTrue();
        assertThat(sources(shards)).containsExactly(Map.entry(id(second), "IMPORT NOT_INDEXED"));
        assertThat(toCheck(shards)).containsOnlyKeys("IMPORT NOT_INDEXED");
    }

    /** What an import adds where the imports are not indexed already is not indexed, however few keys it has. */
    @Test
    public void testImportWhereTheImportsAreNotIndexed() throws Throwable
    {
        createDocuments();
        SSTableReader first = flushKeys(10);
        createDocuments();
        SSTableReader second = flushKeys(10);
        createDocuments();
        LiveShards shards = createIndex();
        flushKeys(10);
        options().large_import_percent = 40;
        commit(shards, first);
        assertThat(sources(shards)).containsExactly(Map.entry(id(first), "IMPORT NOT_INDEXED"));
        // the imports are few now
        flushKeys(8 * INTERVAL);
        commit(shards, second);
        assertThat(sources(shards)).containsOnly(Map.entry(id(first), "IMPORT NOT_INDEXED"),
                                                 Map.entry(id(second), "IMPORT NOT_INDEXED"));
    }

    private static void commit(LiveShards shards, SSTableReader imported)
    {
        assertThat(shards.sstableRecords().committing(TimeUUID.Generator.nextTimeUUID(), OperationType.UNKNOWN, null,
                                                      List.of(), List.of(imported))).isTrue();
    }

    /** @return the cause and the report of a pending sstable up to the token 0, the first range, and after it */
    private static Map<String, String> reports(LiveShards shards, SSTableReader sstable)
    {
        Token minimum = sstable.getPartitioner().getMinimumToken();
        Map<String, Range<Token>> pieces = Map.of("first", new Range<>(minimum, new LongToken(0)),
                                                  "second", new Range<>(new LongToken(0), minimum));
        Map<String, String> reports = new TreeMap<>();
        for (PendingEntry entry : shards.pending())
        {
            if (!sstable.descriptor.id.equals(entry.source()))
                continue;
            for (Map.Entry<String, Range<Token>> piece : pieces.entrySet())
            {
                if (piece.getValue().intersects(entry.ranges()))
                    assertThat(reports.put(piece.getKey(), entry.cause().known() + " " + entry.report().known()))
                    .isNull();
            }
        }
        return reports;
    }

    /**
     * An import whose record the journal cannot sync goes on, at the end of its wait.
     */
    @Test
    public void testImportDoesNotWaitForAStuckJournal() throws Throwable
    {
        createDocuments();
        LiveShards shards = createIndex();
        options().flush_wait_timeout = new DurationSpec.LongMillisecondsBound("5s");
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        try (Fault sync = FaultPoints.stop(SYNC_JOURNAL))
        {
            SSTableReader imported = importKeys(table, 10);
            sync.awaitHit();
            assertThat(live(table)).containsExactly(id(imported));
            assertThat(sources(shards)).containsOnlyKeys(id(imported));
        }
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> shards.journalFailure() == null);
    }

    /**
     * A rewrite takes its wait from the budget, and does not wait for a stuck journal once the budget is spent.
     */
    @Test
    public void testRewritesShareTheirWaits() throws Throwable
    {
        createDocuments();
        LiveShards shards = createIndex();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        List<SSTableReader> inputs = List.of(flushKeys(10));
        createDocuments();
        List<SSTableReader> outputs = List.of(flushKeys(10));
        options().flush_wait_timeout = new DurationSpec.LongMillisecondsBound("1h");
        long timeout = TimeUnit.HOURS.toNanos(1);
        SSTableRecords.WaitBudget budget = new SSTableRecords.WaitBudget(Clock.Global.clock());
        SSTableRecords records = new SSTableRecords(table, shards.journal().journal(), new Unrecorded(() -> {}),
                                                    budget);
        TimeUUID slow = TimeUUID.Generator.nextTimeUUID();
        try (Fault sync = FaultPoints.delay(SYNC_JOURNAL, 100))
        {
            records.committing(slow, OperationType.COMPACTION, null, inputs, outputs);
        }
        assertThat(budget.available(timeout)).isLessThan(timeout);
        records.aborted(slow);

        budget.waited(budget.now() - 2 * timeout);
        try (Fault sync = FaultPoints.stop(SYNC_JOURNAL))
        {
            CompletableFuture.runAsync(() -> records.committing(TimeUUID.Generator.nextTimeUUID(),
                                                                OperationType.COMPACTION, null, inputs, outputs))
                             .get(1, TimeUnit.MINUTES);
            sync.awaitHit();
        }
    }

    /**
     * The rewrites of a run wait for one timeout in all, and a tenth of the time that passes.
     */
    @Test
    public void testBudgetOfTheRewrites()
    {
        long[] now = { 1000 };
        SSTableRecords.WaitBudget budget = new SSTableRecords.WaitBudget(new Clock.Default()
        {
            @Override
            public long nanoTime()
            {
                return now[0];
            }
        });
        assertThat(budget.available(300)).isEqualTo(300);
        long started = budget.now();
        now[0] += 200;
        budget.waited(started);
        assertThat(budget.available(300)).isEqualTo(100);
        started = budget.now();
        now[0] += 100;
        budget.waited(started);
        assertThat(budget.available(300)).isEqualTo(10);
        started = budget.now();
        now[0] += 200;
        budget.waited(started);
        assertThat(budget.available(300)).isZero();
        now[0] += 10_000;
        assertThat(budget.available(300)).isEqualTo(300);
    }
}
