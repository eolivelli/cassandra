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

package org.apache.cassandra.index.json.metrics;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.management.ObjectName;

import com.codahale.metrics.Gauge;
import com.codahale.metrics.Meter;
import com.codahale.metrics.Metric;
import com.codahale.metrics.Timer;
import com.datastax.driver.core.exceptions.OverloadedException;
import com.google.common.base.Strings;
import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.WriteOptions;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.lifecycle.IndexOptions;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.index.json.write.IndexerPool;
import org.apache.cassandra.index.json.write.QueueSpace;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.metrics.CassandraMetricsRegistry;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.MBeanWrapper;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The metrics of a table with a JSON index and those of the node.
 */
public class JsonIndexMetricsTest extends CQLTester
{
    /**
     * Every metric of a table that is delivered. A new one is added here and to the table of the metrics in the
     * operations document, with its type and its unit, and leaves {@link #NOT_IN_THIS_RELEASE}.
     */
    private static final Set<String> TABLE_METRICS = Set.of("AdmissionClosedForSpace",
                                                            "AnalysisCutDocuments",
                                                            "BuildFailures",
                                                            "EntriesDropped",
                                                            "EntriesDroppedOverCeiling",
                                                            "FailedShards",
                                                            "FailedVectorStores",
                                                            "FlushWaitsExpired",
                                                            "Gaps",
                                                            "IncompleteAnswers",
                                                            "IncompleteRanges",
                                                            "MatchFailures",
                                                            "Placeholders",
                                                            "Pressure",
                                                            "QueueDelay",
                                                            "QueueUsedPercent",
                                                            "PatternTermsRead", "ReadsInReducedMode",
                                                            "RefreshLag",
                                                            "RefreshReadFailures",
                                                            "RejectedDocuments",
                                                            "RowsReadByBuilds",
                                                            "ShardCommitTime",
                                                            "SlicesBeingHealed",
                                                            "GapFlushes",
                                                            "StartupRebuilds",
                                                            "UnindexedRanges",
                                                            "VectorDeadPercent", "VectorFreezeMillis",
                                                            "VectorFreezes", "VectorQueue",
                                                            "VectorNativeBytes", "VectorRecentBytes", "VectorWaitMillis",
                                                            "WritesRefusedByCoordinator");

    /** Delivered ahead of the operations document. */
    private static final Set<String> VECTOR_METRICS = Set.of("VectorQueue",
                                                             "VectorDeadPercent",
                                                             "VectorRecentBytes",
                                                             "VectorNativeBytes",
                                                             "VectorFreezes",
                                                             "VectorFreezeMillis",
                                                             "VectorWaitMillis",
                                                             "FailedVectorStores");

    /** The same for the metrics of the node. */
    private static final Set<String> NODE_METRICS = Set.of("IndexerBusyPercent",
                                                           "MergeBacklogBytes",
                                                           "MergeBacklogLimit",
                                                           "QueueUsedPercent",
                                                           "StalledDirectories",
                                                           "ValidationSkipped");

    /** The metrics of the operations document that no node has yet. */
    private static final Pattern NOT_IN_THIS_RELEASE =
        Pattern.compile("(Truncated|Late|Recheck)Documents|GapAge|GapsNeedRestart|MergeRateUsedPercent|" +
                        "BarrierWait|PendingSSTables(Age)?|UnindexedPercent|ShardsNeedOperator|PausedShards|" +
                        "ShardLimitReached|NotOwnedBytes|Journal(WriteFailures|Copies)|" +
                        "OrphanedDirectories|PurgeSuspended|GenerationBuildPaused|Build(Progress|Stalled)|" +
                        "FreeSpaceMargin|BudgetUsedPercent|ReaderStateBytes|LiveDocsBytes|MappedFiles|" +
                        "Queries(Failed)?|DegradedReads|StaleEntriesNotRepaired|Status(EntriesOmitted|NotSent)|" +
                        "ActiveSearches|SearchesRefused|" +
                        "Search(Messages|Rounds|FetchedRows|Continuations|MovedAttempts|EntriesDropped|" +
                        "IncompleteRanges|Latency|FetchLatency|QueueTime)|Disabled|UnreadableFormat|Vector.*");

    private static final Path DOCUMENT = Paths.get("docs", "json-index", "09-OPERATIONS.md");
    private static final Pattern QUOTED = Pattern.compile("`([^`]+)`");

    private static final String PREFIX = "org.apache.cassandra.metrics.JsonIndex.";

    private StorageCompatibilityMode mode;
    private boolean allowCreate;

    @Before
    public void allowCreate()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        allowCreate = settings().allow_create;
        settings().allow_create = true;
    }

    @After
    public void restore()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        settings().allow_create = allowCreate;
        settings().skip_validation = false;
    }

    private static JsonIndexOptions settings()
    {
        return DatabaseDescriptor.getRawConfig().json_index;
    }

    /** @return the metrics whose scope is the table, or that have none when it is null, by name */
    private static Set<String> registered(String table)
    {
        String suffix = table == null ? "" : '.' + KEYSPACE + '.' + table;
        Set<String> names = new TreeSet<>();
        for (String name : CassandraMetricsRegistry.Metrics.getNames())
        {
            if (!name.startsWith(PREFIX) || !name.endsWith(suffix))
                continue;
            String metric = name.substring(PREFIX.length(), name.length() - suffix.length());
            if (metric.indexOf('.') < 0)
                names.add(metric);
        }
        return names;
    }

    private static Metric metric(String name, String table)
    {
        Map<String, Metric> metrics = CassandraMetricsRegistry.Metrics.getMetrics();
        return metrics.get(PREFIX + name + (table == null ? "" : '.' + KEYSPACE + '.' + table));
    }

    private static long gauge(String name, String table)
    {
        return ((Number) ((Gauge<?>) metric(name, table)).getValue()).longValue();
    }

    private static boolean hasBean(String name, String table) throws Exception
    {
        String owner = table == null ? "" : ",keyspace=" + KEYSPACE + ",table=" + table;
        return MBeanWrapper.instance.isRegistered(new ObjectName("org.apache.cassandra.metrics:type=JsonIndex" + owner +
                                                                 ",name=" + name));
    }

    private JsonIndex createIndex() throws Exception
    {
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
        JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        return index;
    }

    @Test
    public void testEveryMetricIsRegisteredUntilTheDrop() throws Throwable
    {
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        assertThat(registered(table)).isEmpty();
        createIndex();

        assertThat(registered(table)).isEqualTo(TABLE_METRICS);
        for (String name : TABLE_METRICS)
            assertThat(hasBean(name, table)).as(name).isTrue();
        assertThat(registered(null)).isEqualTo(NODE_METRICS);
        assertThat(gauge("MergeBacklogLimit", null)).isEqualTo(IndexerPool.node().backlogLimit()).isPositive();
        for (String name : NODE_METRICS)
            assertThat(hasBean(name, null)).as(name).isTrue();
        for (String name : TABLE_METRICS)
        {
            if (metric(name, table) instanceof Gauge)
                assertThat(gauge(name, table)).as(name).isGreaterThanOrEqualTo(0);
        }

        dropIndex("DROP INDEX %s.docs");
        assertThat(registered(table)).isEmpty();
        for (String name : TABLE_METRICS)
            assertThat(hasBean(name, table)).as(name).isFalse();
        assertThat(registered(null)).isEqualTo(NODE_METRICS);

        createIndex();
        assertThat(registered(table)).isEqualTo(TABLE_METRICS);
        schemaChange(formatQuery("DROP TABLE %s"));
        assertThat(registered(table)).isEmpty();
    }

    /** The table of the metrics in the operations document has those of this release, with their scopes and types. */
    @Test
    public void testDocumentedMetrics() throws Throwable
    {
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        createIndex();
        Map<String, String> ofTables = new TreeMap<>();
        Map<String, String> ofNode = new TreeMap<>();
        for (String row : documentedMetrics())
        {
            String[] cells = row.split("\\|");
            Matcher name = QUOTED.matcher(cells[1]);
            while (name.find())
            {
                if (NOT_IN_THIS_RELEASE.matcher(name.group(1)).matches())
                    continue;
                String type = cells[2].trim().split(",")[0];
                Set<String> scopes = Set.of(cells[3].trim().split(", "));
                assertThat(Set.of("node", "table")).as(row).containsAll(scopes);
                if (scopes.contains("table"))
                    assertThat(ofTables.put(name.group(1), type)).as(row).isNull();
                if (scopes.contains("node"))
                    assertThat(ofNode.put(name.group(1), type)).as(row).isNull();
            }
        }
        Map<String, String> ofTable = types(table);
        ofTable.keySet().removeAll(VECTOR_METRICS);
        assertThat(ofTables).isEqualTo(ofTable);
        assertThat(ofNode).isEqualTo(types(null));
    }

    /** @return the rows of the table of the metrics, without its head */
    private static Set<String> documentedMetrics() throws IOException
    {
        String document = new String(Files.readAllBytes(DOCUMENT), StandardCharsets.UTF_8);
        int start = document.indexOf("### 21.1 Metrics and alerts");
        int end = document.indexOf("### 21.2", start);
        assertThat(start).isPositive();
        assertThat(end).isGreaterThan(start);
        Set<String> rows = new TreeSet<>();
        for (String line : document.substring(start, end).split("\n"))
        {
            if (line.startsWith("| `"))
                rows.add(line);
        }
        assertThat(rows).isNotEmpty();
        return rows;
    }

    /** @return the types of the registered metrics by name, as the operations document writes them */
    private static Map<String, String> types(String table)
    {
        Map<String, String> types = new TreeMap<>();
        for (String name : registered(table))
        {
            Metric metric = metric(name, table);
            types.put(name, metric instanceof Timer ? "timer" : metric instanceof Meter ? "meter" : "gauge");
        }
        return types;
    }

    /**
     * Of two document indexes created at once, the one that takes the role has the metrics of the table, whatever
     * happens to the other, which has them once it takes the role back.
     */
    @Test
    public void testIndexThatTakesTheDocumentRoleHasTheMetrics() throws Throwable
    {
        // the id of an index is made from its name, and the lowest one has the role
        boolean ordered = UUID.nameUUIDFromBytes("doc_a".getBytes())
                              .compareTo(UUID.nameUUIDFromBytes("doc_b".getBytes())) < 0;
        String winner = ordered ? "doc_a" : "doc_b";
        String loser = ordered ? "doc_b" : "doc_a";
        for (String dropped : new String[]{ loser, winner })
        {
            String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
            injectIndex(loser);
            Metric ofLoser = metric("QueueDelay", table);
            injectIndex(winner);
            Timer delay = (Timer) metric("QueueDelay", table);
            assertThat(delay).isNotSameAs(ofLoser);
            execute("INSERT INTO %s (k, doc) VALUES (1, '{\"a\": 1}')");
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> delay.getCount() == 1);

            dropIndex("DROP INDEX %s." + dropped);
            if (dropped.equals(winner))
            {
                assertThat(registered(table)).isEqualTo(TABLE_METRICS);
                Index back = getCurrentColumnFamilyStore().indexManager.getIndexByName(loser);
                Awaitility.await().atMost(1, TimeUnit.MINUTES)
                          .until(() -> getCurrentColumnFamilyStore().indexManager.isIndexQueryable(back));
                Timer ofBack = (Timer) metric("QueueDelay", table);
                assertThat(ofBack).isNotSameAs(delay);
                long before = ofBack.getCount();
                execute("INSERT INTO %s (k, doc) VALUES (2, '{\"a\": 2}')");
                Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> ofBack.getCount() == before + 1);
            }
            else
            {
                assertThat(registered(table)).isEqualTo(TABLE_METRICS);
                assertThat(hasBean("QueueDelay", table)).isTrue();
                execute("INSERT INTO %s (k, doc) VALUES (2, '{\"a\": 2}')");
                Awaitility.await().atMost(1, TimeUnit.MINUTES)
                          .until(() -> ((Timer) metric("QueueDelay", table)).getCount() == 2);
            }
            // the names of the indexes are free again in the keyspace
            schemaChange(formatQuery("DROP TABLE %s"));
            assertThat(registered(table)).isEmpty();
        }
    }

    /** Adds an index to the table without the checks of {@code CREATE INDEX}, as a concurrent statement can. */
    private void injectIndex(String name) throws Exception
    {
        TableMetadata table = currentTableMetadata();
        Map<String, String> options = new HashMap<>();
        options.put("class_name", "JsonIndex");
        options = IndexOptions.complete(options, DocumentLimits.builder().build(), Integer.MAX_VALUE);
        options.put("target", "doc");
        IndexMetadata index = IndexMetadata.fromSchemaMetadata(name, IndexMetadata.Kind.CUSTOM, options);
        TableMetadata updated = table.unbuild().indexes(table.indexes.with(index)).build();
        Schema.instance.transform(schema -> {
            KeyspaceMetadata keyspace = schema.getNullable(updated.keyspace);
            return schema.withAddedOrUpdated(keyspace.withSwapped(keyspace.tables.withSwapped(updated)));
        }, false);
        ((JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(name)).lifecycle().initialization()
                                                                                     .get(1, TimeUnit.MINUTES);
    }

    /** The two timers are in microseconds. */
    @Test
    public void testUnitOfTheTimers()
    {
        WriteMetrics metrics = new WriteMetrics();
        for (Timer timer : new Timer[]{ metrics.queueDelay, metrics.shardCommitTime })
        {
            timer.update(5, TimeUnit.MILLISECONDS);
            // the reservoir rounds up to the bound of its bucket
            assertThat(timer.getSnapshot().getMax()).isBetween(5_000L, 6_000L);
        }
    }

    /**
     * An index created again has metrics of its own, that measure it and not the dropped one.
     */
    @Test
    public void testIndexCreatedAgainStartsFromZero() throws Throwable
    {
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        JsonIndex first = createIndex();
        execute("INSERT INTO %s (k, doc) VALUES (1, '{\"a\": 1}')");
        execute("INSERT INTO %s (k, doc) VALUES (2, '{\"a\": 2}')");
        execute("DELETE FROM %s WHERE k = 2");
        Timer delay = (Timer) metric("QueueDelay", table);
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> delay.getCount() == 3);
        getCurrentColumnFamilyStore().forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        Timer commits = (Timer) metric("ShardCommitTime", table);
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> commits.getCount() > 0);
        first.lifecycle().shards().queues().queues().get(0).fail(new IllegalStateException("test"));
        assertThat(gauge("FailedShards", table)).isEqualTo(1);

        dropIndex("DROP INDEX %s.docs");
        JsonIndex second = createIndex();
        assertThat(((Timer) metric("QueueDelay", table)).getCount()).isZero();
        assertThat(gauge("FailedShards", table)).isZero();
        execute("INSERT INTO %s (k, doc) VALUES (3, '{\"a\": 3}')");
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> ((Timer) metric("QueueDelay", table)).getCount() == 1);
        assertThat(delay.getCount()).isEqualTo(3);
        for (ShardQueue queue : second.lifecycle().shards().queues().queues())
            assertThat(queue.hasFailed()).isFalse();
    }

    /** Each gauge of a table reads its own value, and 0 while no shard is open. */
    @Test
    public void testValueOfEachGauge()
    {
        AtomicReference<JsonIndexTableMetrics.Shards> open = new AtomicReference<>();
        JsonIndexTableMetrics metrics = new JsonIndexTableMetrics(KEYSPACE, "values", new WriteMetrics(),
                                                                  new ReadMetrics(), open::get);
        try
        {
            Map<String, Long> values = Map.ofEntries(Map.entry("QueueUsedPercent", 1L),
                                                     Map.entry("Pressure", 2L),
                                                     Map.entry("RefreshLag", 3L),
                                                     Map.entry("EntriesDropped", 4L),
                                                     Map.entry("Gaps", 5L),
                                                     Map.entry("FlushWaitsExpired", 6L),
                                                     Map.entry("RejectedDocuments", 7L),
                                                     Map.entry("RefreshReadFailures", 8L),
                                                     Map.entry("FailedShards", 9L),
                                                     Map.entry("ReadsInReducedMode", 10L),
                                                     Map.entry("PatternTermsRead", 16L),
                                                     Map.entry("BuildFailures", 11L),
                                                     Map.entry("UnindexedRanges", 12L),
                                                     Map.entry("IncompleteRanges", 17L),
                                                     Map.entry("RowsReadByBuilds", 13L),
                                                     Map.entry("StartupRebuilds", 14L),
                                                     Map.entry("Placeholders", 15L),
                                                     Map.entry("AnalysisCutDocuments", 21L),
                                                     Map.entry("EntriesDroppedOverCeiling", 17L),
                                                     Map.entry("AdmissionClosedForSpace", 18L),
                                                     Map.entry("SlicesBeingHealed", 19L),
                                                     Map.entry("GapFlushes", 20L),
                                                     Map.entry("VectorQueue", 22L),
                                                     Map.entry("VectorDeadPercent", 23L),
                                                     Map.entry("VectorRecentBytes", 24L),
                                                     Map.entry("VectorNativeBytes", 29L),
                                                     Map.entry("VectorFreezes", 25L),
                                                     Map.entry("VectorFreezeMillis", 26L),
                                                     Map.entry("VectorWaitMillis", 27L),
                                                     Map.entry("FailedVectorStores", 28L));
            for (String name : values.keySet())
                assertThat(gauge(name, "values")).as(name).isZero();
            open.set(new FixedValues());
            for (String name : TABLE_METRICS)
            {
                if (metric(name, "values") instanceof Gauge)
                    assertThat(gauge(name, "values")).as(name).isEqualTo(values.get(name));
            }
        }
        finally
        {
            metrics.release();
        }
        assertThat(registered("values")).isEmpty();
    }

    /**
     * The pressure of the table, and the writes that the admission refuses for it: each one counts once, and those that
     * pass do not.
     */
    @Test
    public void testWritesRefusedForThePressure() throws Throwable
    {
        // the admission counts the replicas of the key: this node must be in the ring
        requireNetwork();
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        // the shards are several on a machine with enough processors: the pressure is the one on the shard of the key
        DecoratedKey key = getCurrentColumnFamilyStore().decorateKey(Int32Type.instance.decompose(2));
        ShardQueue queue = createIndex().lifecycle().shards().queues().queueOf(key);
        Meter refused = (Meter) metric("WritesRefusedByCoordinator", table);
        int mark = settings().admission_high_mark;
        queue.setPressureFloor(mark - 1);
        assertThat(gauge("Pressure", table)).isEqualTo(mark - 1);
        executeNet("INSERT INTO %s (k, doc) VALUES (2, '{}')");
        assertThat(refused.getCount()).isZero();

        queue.setPressureFloor(mark);
        for (int write = 1; write <= 2; write++)
        {
            assertThatThrownBy(() -> executeNet("INSERT INTO %s (k, doc) VALUES (2, '{}')"))
            .isInstanceOf(OverloadedException.class);
            assertThat(refused.getCount()).isEqualTo(write);
        }
        queue.setPressureFloor(0);
        executeNet("INSERT INTO %s (k, doc) VALUES (2, '{}')");
        assertThat(refused.getCount()).isEqualTo(2);
    }

    /**
     * What the table holds in the space of the queues, from the time a write is prepared until its entry is dropped.
     */
    @Test
    public void testQueueUsed() throws Throwable
    {
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        JsonIndex index = createIndex();
        assertThat(gauge("QueueUsedPercent", table)).isZero();
        // a tenth of the space
        int length = (int) (QueueSpace.writes().capacity() / 10);
        PartitionUpdate.SimpleBuilder update = PartitionUpdate.simpleBuilder(getCurrentColumnFamilyStore().metadata(),
                                                                             1);
        update.row().add("doc", Strings.repeat("x", length));
        Index.PreparedWrite prepared = index.writes().prepareWrite(update.build(), WriteOptions.DEFAULT);
        assertThat(gauge("QueueUsedPercent", table)).isEqualTo(index.lifecycle().shards().queues().spaceFill())
                                                    .isBetween(5L, 50L);
        assertThat(gauge("QueueUsedPercent", null)).isBetween(5L, 50L);
        prepared.writeContextClosed();
        assertThat(gauge("QueueUsedPercent", table)).isZero();
    }

    @Test
    public void testValidationSkipped() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        createIndex();
        assertThat(gauge("ValidationSkipped", null)).isZero();
        settings().skip_validation = true;
        assertThat(gauge("ValidationSkipped", null)).isEqualTo(1);
    }

    private static class FixedValues implements JsonIndexTableMetrics.Shards
    {
        @Override
        public long vectorQueue()
        {
            return 22;
        }

        @Override
        public long vectorDeadPercent()
        {
            return 23;
        }

        @Override
        public long vectorRecentBytes()
        {
            return 24;
        }

        @Override
        public long vectorNativeBytes()
        {
            return 29;
        }

        @Override
        public long vectorFreezes()
        {
            return 25;
        }

        @Override
        public long vectorFreezeMillis()
        {
            return 26;
        }

        @Override
        public long vectorWaitMillis()
        {
            return 27;
        }

        @Override
        public long failedVectorStores()
        {
            return 28;
        }

        @Override
        public int queueUsedPercent()
        {
            return 1;
        }

        @Override
        public int pressure()
        {
            return 2;
        }

        @Override
        public long admissionClosedMillis()
        {
            return 18;
        }

        @Override
        public long refreshLagMillis()
        {
            return 3;
        }

        @Override
        public long droppedEntries()
        {
            return 4;
        }

        @Override
        public long droppedOverCeiling()
        {
            return 17;
        }

        @Override
        public int shardsWithGaps()
        {
            return 5;
        }

        @Override
        public int slicesBeingHealed()
        {
            return 19;
        }

        @Override
        public long gapFlushes()
        {
            return 20;
        }

        @Override
        public long expiredFlushWaits()
        {
            return 6;
        }

        @Override
        public long rejectedDocuments()
        {
            return 7;
        }

        @Override
        public long failedReads()
        {
            return 8;
        }

        @Override
        public int failedShards()
        {
            return 9;
        }

        @Override
        public long failedBuilds()
        {
            return 11;
        }

        @Override
        public long rowsReadByBuilds()
        {
            return 13;
        }

        @Override
        public long startupRebuilds()
        {
            return 14;
        }

        @Override
        public long placeholders()
        {
            return 15;
        }

        @Override
        public long analysisCutDocuments()
        {
            return 21;
        }

        @Override
        public long patternTermsRead()
        {
            return 16;
        }

        @Override
        public long readsInReducedMode()
        {
            return 10;
        }

        @Override
        public int unindexedRanges()
        {
            return 12;
        }

        @Override
        public int incompleteRanges()
        {
            return 17;
        }
    }
}
