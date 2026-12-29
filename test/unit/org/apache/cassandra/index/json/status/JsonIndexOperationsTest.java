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

package org.apache.cassandra.index.json.status;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.awaitility.Awaitility;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.journal.CodedValue;
import org.apache.cassandra.index.json.journal.PendingEntry;
import org.apache.cassandra.index.json.journal.Target;
import org.apache.cassandra.index.json.write.RefreshScheduler;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class JsonIndexOperationsTest extends CQLTester
{
    private final JsonIndexOperationsMBean operations = JsonIndexOperations.instance;

    private StorageCompatibilityMode mode;
    private boolean allowCreate;

    @Before
    public void allowCreate()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        allowCreate = options().allow_create;
        options().allow_create = true;
    }

    @After
    public void restore()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        options().allow_create = allowCreate;
    }

    private static JsonIndexOptions options()
    {
        return DatabaseDescriptor.getRawConfig().json_index;
    }

    private void createIndexedTable() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        createIndexAsync("CREATE CUSTOM INDEX " + index() + " ON %s (doc) USING 'JsonIndex'");
        execute("INSERT INTO %s (k, doc) VALUES (1, '{\"a\":1}')");
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> status().get("state").equals("built"));
    }

    /** The name is unique in the keyspace, which has the tables of every test. */
    private String index()
    {
        return "docs_" + currentTable();
    }

    private Map<String, String> status()
    {
        List<Map<String, String>> indexes = operations.status(KEYSPACE + '.' + currentTable());
        assertThat(indexes).hasSize(1);
        return indexes.get(0);
    }

    @Test
    public void testStatus() throws Throwable
    {
        createIndexedTable();
        assertThat(status()).containsEntry("keyspace_name", KEYSPACE)
                            .containsEntry("table_name", currentTable())
                            .containsEntry("index_name", index())
                            .containsEntry("kind", "document")
                            .containsEntry("queryable", "true")
                            .containsEntry("pending_ranges", "0")
                            .containsEntry("incomplete_ranges", "0")
                            .doesNotContainKeys("path", "reason", "not_indexed", "incomplete", "to_build")
                            .containsKey("nodes");

        String first = currentTable();
        createIndexedTable();
        Set<String> tables = new HashSet<>();
        for (Map<String, String> index : operations.status(null))
            tables.add(index.get("table_name"));
        assertThat(tables).contains(first, currentTable());
    }

    @Test
    public void testStatusTellsTheRangesAndWhy() throws Throwable
    {
        createIndexedTable();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        for (int k = 100; k < 200; k++)
            execute("INSERT INTO %s (k, doc) VALUES (?, '{\"a\":1}')", k);
        flush();
        Set<SSTableReader> before = Set.copyOf(table.getLiveSSTables());
        // few enough for the report as incomplete
        execute("INSERT INTO %s (k, doc) VALUES (1000, '{\"a\":1}')");
        flush();
        Set<SSTableReader> received = new HashSet<>(table.getLiveSSTables());
        received.removeAll(before);
        assertThat(received).hasSize(1);
        TimeUUID repair = TimeUUID.Generator.nextTimeUUID();
        table.indexManager.onSSTablesCommitting(repair, OperationType.STREAM, StreamOperation.REPAIR, List.of(),
                                                received, null);
        assertThat(status()).containsEntry("queryable", "true").containsEntry("incomplete_ranges", "1")
                            .doesNotContainKey("not_indexed");
        assertThat(status().get("incomplete")).matches("\\[-?\\d+, -?\\d+]");
        assertThat(status().get("to_build")).startsWith("repair, incomplete: 1 since 20");
        table.indexManager.onTransactionAborted(repair);
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> !status().containsKey("incomplete"));
    }

    @Test
    public void testLongListsAreCut()
    {
        assertThat(JsonIndexOperations.ranges(TokenIntervals.of(3, 5))).isEqualTo("[3, 5]");
        List<TokenIntervals.Interval> intervals = new ArrayList<>();
        for (int i = 0; i < JsonIndexOperations.MAX_RANGES; i++)
            intervals.add(new TokenIntervals.Interval(10L * i, 10L * i + 1));
        assertThat(JsonIndexOperations.ranges(TokenIntervals.of(intervals)).split("\n"))
        .hasSize(JsonIndexOperations.MAX_RANGES).startsWith("[0, 1]", "[10, 11]").doesNotContain("and 0 more");
        intervals.add(new TokenIntervals.Interval(-5, -3));
        intervals.add(new TokenIntervals.Interval(-50, -10));
        assertThat(JsonIndexOperations.ranges(TokenIntervals.of(intervals)).split("\n"))
        .hasSize(JsonIndexOperations.MAX_RANGES + 1).endsWith("and 2 more");
    }

    @Test
    public void testWaitingRowsAreGroupedByCause()
    {
        assertThat(JsonIndexOperations.waitingRows(List.of())).isEmpty();
        assertThat(JsonIndexOperations.waitingRows(List.of(
            pending(PendingEntry.Cause.REPAIR, PendingEntry.Report.INCOMPLETE, 2_000),
            pending(PendingEntry.Cause.FIRST_BUILD, PendingEntry.Report.NOT_INDEXED, 3_000),
            pending(PendingEntry.Cause.REPAIR, PendingEntry.Report.INCOMPLETE, 1_000))))
        .isEqualTo("first build, not indexed: 1 since 1970-01-01T00:00:03Z\n" +
                   "repair, incomplete: 2 since 1970-01-01T00:00:01Z");
    }

    private static PendingEntry pending(PendingEntry.Cause cause, PendingEntry.Report report, long since)
    {
        Token minimum = Murmur3Partitioner.instance.getMinimumToken();
        return new PendingEntry(Target.generation(1), List.of(new Range<>(minimum, minimum)), null,
                                CodedValue.of(PendingEntry.Mode.PLAIN), CodedValue.of(cause), CodedValue.of(report),
                                since);
    }

    @Test
    public void testRefusedTables() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        assertRefused("docs", "A table is given as <keyspace>.<table>, not as docs");
        assertRefused("none.docs", "There is no table none.docs");
        assertRefused(KEYSPACE + ".none", "There is no table " + KEYSPACE + ".none");
        String table = KEYSPACE + '.' + currentTable();
        assertRefused(table, "The table " + table + " has no JSON index");
    }

    private void assertRefused(String table, String message)
    {
        assertThatThrownBy(() -> operations.status(table)).isInstanceOf(IllegalArgumentException.class)
                                                          .hasMessage(message);
    }

    private Map<String, String> setting(String name)
    {
        List<Map<String, String>> settings = operations.settings(name);
        assertThat(settings).hasSize(1);
        return settings.get(0);
    }

    /** The timer does not go on with the delay of the interval before. */
    @Test
    public void testANewRefreshIntervalIsFollowedAtOnce()
    {
        RefreshScheduler scheduler = RefreshScheduler.node();
        int start = options().refresh_interval_ms;
        try
        {
            operations.setSetting("refresh_max_interval_ms", "3600000");
            operations.setSetting("refresh_interval_ms", "3600000");
            assertThat(scheduler.tickDelayNanos()).isEqualTo(TimeUnit.HOURS.toNanos(1));
        }
        finally
        {
            operations.resetSetting("refresh_interval_ms");
            operations.resetSetting("refresh_max_interval_ms");
        }
        assertThat(scheduler.tickDelayNanos()).isEqualTo(TimeUnit.MILLISECONDS.toNanos(start));
    }

    @Test
    public void testSettings()
    {
        String start = Integer.toString(options().build_share);
        try
        {
            assertThat(operations.setSetting("build_share", "41"))
            .isEqualTo("build_share was " + start + " and is 41 on this node until it stops");
            assertThat(options().build_share).isEqualTo(41);
            assertThat(setting("build_share")).containsEntry("setting", "build_share").containsEntry("value", "41")
                                              .containsEntry("origin", "runtime").containsEntry("start_value", start)
                                              .containsEntry("change", "runtime").containsEntry("note", "");
        }
        finally
        {
            assertThat(operations.resetSetting("build_share"))
            .isEqualTo("build_share was 41 and is " + start + " on this node");
        }
        assertThat(options().build_share).isEqualTo(Integer.parseInt(start));
        assertThat(setting("build_share").get("origin")).isIn("default", "yaml");

        assertThat(operations.settings(null)).hasSizeGreaterThan(80).contains(setting("build_share"));
        assertThat(setting("queue_space")).containsEntry("change", "restart");
        assertThat(setting("purge_interval")).containsEntry("note", "no effect in this release");
        assertThat(setting("min_free_space")).containsEntry("value", "the default of each data directory");
        try
        {
            assertThat(operations.setSetting("purge_interval", "20m"))
            .endsWith("Nothing reads this setting in this release");
        }
        finally
        {
            operations.resetSetting("purge_interval");
        }
    }
}
