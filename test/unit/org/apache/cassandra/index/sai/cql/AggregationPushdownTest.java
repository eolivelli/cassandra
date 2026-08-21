/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.index.sai.cql;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;

import org.junit.Test;

import org.apache.cassandra.cql3.CQLStatement;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.aggregation.AggregationSpecification;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.aggregation.AggregationOptions;
import org.apache.cassandra.index.sai.aggregation.GroupScanExecutor;
import org.apache.cassandra.index.sai.disk.io.IndexFileUtils;
import org.apache.cassandra.index.sai.disk.io.IndexInputReader;
import org.apache.cassandra.index.sai.disk.v1.Segment;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.RandomAccessReader;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.messages.ResultMessage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for partial-aggregate pushdown ("Mode P") of GROUP BY on a SAI-indexed non-primary-key column:
 * {@code SELECT ... GROUP BY <indexed col> WITH aggregation_options = {'mode':'index',
 * 'staleness':'assume_immutable'}}. The replicas compute per-group partial counts directly from the index term
 * dictionaries and postings (without materializing rows) and the coordinator reduces the partials by group value.
 * <p>
 * These tests exercise the {@code staleness:'assume_immutable'} variant, which assumes append-only data: stale
 * index postings of updated/deleted rows are counted, which is asserted explicitly by the over-count tests below.
 * The exact variant ({@code staleness:'exact'}, the default) is covered by {@code AggregationPushdownExactTest}.
 */
public class AggregationPushdownTest extends SAITester
{
    private static final String SELECTION =
        "SELECT category, count(*), count(category), min(category), max(category) FROM %s";
    private static final String MODE_INDEX =
        " WITH aggregation_options = {'mode':'index', 'staleness':'assume_immutable'}";
    private static final String MODE_ROWS =
        " WITH aggregation_options = {'mode':'rows'}";
    private static final String PUSHDOWN_QUERY = SELECTION + " GROUP BY category" + MODE_INDEX;
    private static final String ROWS_QUERY = SELECTION + " GROUP BY category" + MODE_ROWS;

    /** A row of the test data set: (pk, ck, category). */
    private static final class TestRow
    {
        final int pk;
        final int ck;
        final String category;

        TestRow(int pk, int ck, String category)
        {
            this.pk = pk;
            this.ck = ck;
            this.category = category;
        }
    }

    private void createTableAndIndexes()
    {
        createTable("CREATE TABLE %s (pk int, ck int, category text, vendor text, price int, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(category) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(vendor) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(price) USING 'StorageAttachedIndex'");
        disableCompaction();
    }

    private void insert(List<TestRow> rows, int pk, int ck, String category)
    {
        execute("INSERT INTO %s (pk, ck, category, vendor, price) VALUES (?, ?, ?, ?, ?)",
                pk, ck, category, "v" + (pk % 2), pk);
        rows.removeIf(r -> r.pk == pk && r.ck == ck);
        rows.add(new TestRow(pk, ck, category));
    }

    /**
     * Ground truth: one row per distinct non-null category, in category order, with
     * (category, count(*), count(category), min(category), max(category)).
     */
    private static Object[][] expectedGroups(List<TestRow> rows, Predicate<TestRow> filter)
    {
        TreeMap<String, Long> groups = new TreeMap<>();
        for (TestRow row : rows)
        {
            if (row.category == null || !filter.test(row))
                continue;
            groups.merge(row.category, 1L, Long::sum);
        }

        Object[][] result = new Object[groups.size()][];
        int i = 0;
        for (Map.Entry<String, Long> e : groups.entrySet())
            result[i++] = row(e.getKey(), e.getValue(), e.getValue(), e.getKey(), e.getKey());
        return result;
    }

    /**
     * Asserts that mode 'index' (pushdown), mode 'rows' (Mode R) and the client-side ground truth all agree.
     * Only sound for append-only data sets.
     */
    private void assertPushdownGroups(List<TestRow> rows)
    {
        Object[][] expected = expectedGroups(rows, r -> true);
        assertRows(execute(PUSHDOWN_QUERY), expected);
        assertRows(execute(ROWS_QUERY), expected);
    }

    private static String maxGroupsOptions(int maxGroups)
    {
        return " WITH aggregation_options = {'mode':'index', 'staleness':'assume_immutable', 'max_groups':'" + maxGroups + "'}";
    }

    /**
     * Executes the query through the distributed (StorageProxy) read path with the given consistency level, unlike
     * {@link #execute(String, Object...)} which uses the node-local internal execution. On this single-node cluster
     * this exercises the whole Mode P transport: replica-side group scan, response serialization of the synthetic
     * partials (including the synthetic count column), and the coordinator-side reduction.
     */
    private UntypedResultSet executeWithConsistency(String query, ConsistencyLevel consistencyLevel)
    {
        ClientState state = ClientState.forInternalCalls();
        QueryState queryState = new QueryState(state);

        CQLStatement statement = QueryProcessor.parseStatement(formatQuery(query), queryState.getClientState());
        statement.validate(queryState.getClientState());

        QueryOptions options = QueryOptions.forInternalCalls(Collections.emptyList());
        options.updateConsistency(consistencyLevel);

        ResultMessage.Rows rows = (ResultMessage.Rows) statement.execute(queryState, options, Dispatcher.RequestTime.forImmediateExecution());
        return UntypedResultSet.create(rows.result);
    }

    @Test
    public void testPushdownThroughWriteLifecycle()
    {
        createTableAndIndexes();
        List<TestRow> rows = new ArrayList<>();

        // Memtable only
        insert(rows, 1, 1, "apple");
        insert(rows, 1, 2, "banana");
        insert(rows, 2, 1, "apple");
        insert(rows, 3, 1, "cherry");
        assertPushdownGroups(rows);

        // Flushed to a single sstable
        flush();
        assertPushdownGroups(rows);

        // Mixed memtable + sstable with overlapping groups
        insert(rows, 4, 1, "banana");
        insert(rows, 5, 1, null); // null grouped column: not indexed, not part of any group
        insert(rows, 6, 1, "date");
        assertPushdownGroups(rows);

        // Multiple sstables with overlapping groups
        flush();
        insert(rows, 7, 1, "apple");
        insert(rows, 8, 1, "cherry");
        flush();
        assertPushdownGroups(rows);

        // Mixed memtable + multiple sstables
        insert(rows, 9, 1, "banana");
        assertPushdownGroups(rows);

        // Compacted to a single sstable
        flush();
        compact();
        assertPushdownGroups(rows);
    }

    @Test
    public void testAggregatesOnlySelections()
    {
        createTableAndIndexes();
        List<TestRow> rows = new ArrayList<>();
        insert(rows, 1, 1, "apple");
        insert(rows, 2, 1, "apple");
        insert(rows, 3, 1, "banana");
        flush();
        insert(rows, 4, 1, "banana");
        insert(rows, 5, 1, "banana");

        // The grouped column is fetched internally (it carries the group value) but not returned
        assertRows(execute("SELECT count(*) FROM %s GROUP BY category" + MODE_INDEX), row(2L), row(3L));
        assertRows(execute("SELECT max(category), count(category) FROM %s GROUP BY category" + MODE_INDEX),
                   row("apple", 2L), row("banana", 3L));
    }

    @Test
    public void testMultiSegmentSSTables()
    {
        // Force tiny index segments so that the group scan k-way merges several segments per sstable
        long previous = SegmentBuilder.updateLastValidSegmentRowId(7);
        try
        {
            createTableAndIndexes();
            List<TestRow> rows = new ArrayList<>();

            for (int i = 0; i < 40; i++)
                insert(rows, i, 0, "cat" + (i % 6));
            flush();
            for (int i = 40; i < 80; i++)
                insert(rows, i, 0, "cat" + (i % 9));
            flush();
            // ... plus overlapping data still in the memtable
            for (int i = 80; i < 100; i++)
                insert(rows, i, 0, "cat" + (i % 4));

            assertPushdownGroups(rows);
        }
        finally
        {
            SegmentBuilder.updateLastValidSegmentRowId(previous);
        }
    }

    @Test
    public void testDistributedReadPathAndConsistencyLevelGate()
    {
        createTableAndIndexes();
        List<TestRow> rows = new ArrayList<>();
        insert(rows, 1, 1, "apple");
        insert(rows, 2, 1, "banana");
        flush();
        insert(rows, 3, 1, "apple");
        insert(rows, 4, 1, "cherry");
        flush();
        insert(rows, 5, 1, "banana");

        Object[][] expected = expectedGroups(rows, r -> true);

        // The distributed path serializes the synthetic partials in a ReadResponse and reduces them at the
        // coordinator, in a single page, at CL ONE / LOCAL_ONE
        assertRows(executeWithConsistency(PUSHDOWN_QUERY, ConsistencyLevel.ONE), expected);
        assertRows(executeWithConsistency(PUSHDOWN_QUERY, ConsistencyLevel.LOCAL_ONE), expected);

        // Unlike Mode R (which, like other top-k queries, silently downgrades with a warning), forced mode 'index'
        // rejects consistency levels that would need cross-replica reconciliation of the partials
        assertThatThrownBy(() -> executeWithConsistency(PUSHDOWN_QUERY, ConsistencyLevel.QUORUM))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessage(String.format(SelectStatement.AGGREGATION_PUSHDOWN_CL_ERROR, ConsistencyLevel.QUORUM));
        assertThatThrownBy(() -> executeWithConsistency(PUSHDOWN_QUERY, ConsistencyLevel.ALL))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessage(String.format(SelectStatement.AGGREGATION_PUSHDOWN_CL_ERROR, ConsistencyLevel.ALL));

        // SERIAL levels are rejected by the top-k validation shared with Mode R
        assertThatThrownBy(() -> executeWithConsistency(PUSHDOWN_QUERY, ConsistencyLevel.SERIAL))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessage(String.format(SelectStatement.TOPK_CONSISTENCY_LEVEL_ERROR, ConsistencyLevel.SERIAL));

        // Mode R still downgrades instead of failing
        assertRows(executeWithConsistency(ROWS_QUERY, ConsistencyLevel.QUORUM), expected);
    }

    @Test
    public void testOverCountWithStaleUpdatesUnderAssumeImmutable()
    {
        createTableAndIndexes();
        insert(new ArrayList<>(), 1, 1, "apple");
        insert(new ArrayList<>(), 2, 1, "apple");
        insert(new ArrayList<>(), 3, 1, "banana");
        flush();

        // Move pk=1 from 'apple' to 'banana'. The sstable index still lists pk=1 under 'apple' and nothing
        // invalidates that posting: this is exactly the over-count the mandatory 'assume_immutable' assertion
        // acknowledges (asserted here on purpose: under updates Mode P SHOULD over-count).
        execute("INSERT INTO %s (pk, ck, category) VALUES (1, 1, 'banana')");

        // Exact row-fed execution sees the reconciled rows
        assertRows(execute(ROWS_QUERY), row("apple", 1L, 1L, "apple", "apple"), row("banana", 2L, 2L, "banana", "banana"));

        // Pushdown counts the stale 'apple' posting of pk=1 as well as its new 'banana' entry
        ClientWarn.instance.captureWarnings();
        assertRows(execute(PUSHDOWN_QUERY), row("apple", 2L, 2L, "apple", "apple"), row("banana", 2L, 2L, "banana", "banana"));

        // ... and the overlapping-sources tripwire warns about the risk
        List<String> warnings = ClientWarn.instance.getWarnings();
        ClientWarn.instance.resetWarnings();
        assertThat(warnings).isNotNull();
        assertThat(warnings).anyMatch(w -> w.contains("over-count") && w.contains("overlapping"));

        // Compaction reconciles the row versions, making pushdown exact again (and silencing the tripwire)
        flush();
        compact();
        ClientWarn.instance.captureWarnings();
        assertRows(execute(PUSHDOWN_QUERY), row("apple", 1L, 1L, "apple", "apple"), row("banana", 2L, 2L, "banana", "banana"));
        List<String> afterCompaction = ClientWarn.instance.getWarnings();
        ClientWarn.instance.resetWarnings();
        assertThat(afterCompaction == null || afterCompaction.stream().noneMatch(w -> w.contains("over-count"))).isTrue();
    }

    @Test
    public void testDeletesAndTombstoneTripwireWarning()
    {
        createTableAndIndexes();
        insert(new ArrayList<>(), 1, 1, "apple");
        insert(new ArrayList<>(), 2, 1, "apple");
        insert(new ArrayList<>(), 3, 1, "cherry");

        // Deleting a row that only ever lived in the memtable removes its entry from the memtable index in place,
        // so memtable-only pushdown remains exact
        execute("DELETE FROM %s WHERE pk = 3 AND ck = 1");
        assertRows(execute(ROWS_QUERY), row("apple", 2L, 2L, "apple", "apple"));
        assertRows(execute(PUSHDOWN_QUERY), row("apple", 2L, 2L, "apple", "apple"));

        // Add another 'cherry' row and flush it, then delete it: the sstable index posting is immutable, so
        // pushdown over-counts the deleted row (this is exactly what 'assume_immutable' acknowledges). While the
        // tombstone is only in the memtable, the tripwire cannot see it: this is a documented gap until the
        // StalenessDetector lands (memtables have no tombstone metadata).
        insert(new ArrayList<>(), 4, 1, "cherry");
        flush();
        execute("DELETE FROM %s WHERE pk = 4 AND ck = 1");
        assertRows(execute(ROWS_QUERY), row("apple", 2L, 2L, "apple", "apple"));
        assertRows(execute(PUSHDOWN_QUERY),
                   row("apple", 2L, 2L, "apple", "apple"),
                   row("cherry", 1L, 1L, "cherry", "cherry"));

        // Once the tombstone is flushed, the view contains an sstable with tombstones (even though that sstable has
        // no indexed content) and the tombstone tripwire warns about the over-count risk
        flush();
        ClientWarn.instance.captureWarnings();
        assertRows(execute(PUSHDOWN_QUERY),
                   row("apple", 2L, 2L, "apple", "apple"),
                   row("cherry", 1L, 1L, "cherry", "cherry"));
        List<String> warnings = ClientWarn.instance.getWarnings();
        ClientWarn.instance.resetWarnings();
        assertThat(warnings).isNotNull();
        assertThat(warnings).anyMatch(w -> w.contains("over-count") && w.contains("tombstones"));

        // Compaction purges the tombstone and the stale posting, making pushdown exact again
        compact();
        assertRows(execute(PUSHDOWN_QUERY), row("apple", 2L, 2L, "apple", "apple"));
    }

    @Test
    public void testTokenRangeRestriction()
    {
        createTableAndIndexes();
        List<TestRow> rows = new ArrayList<>();
        for (int i = 0; i < 30; i++)
            insert(rows, i, 0, "cat" + (i % 4));
        flush();
        for (int i = 30; i < 60; i++)
            insert(rows, i, 0, "cat" + (i % 5));

        // Client-side ground truth for the token-restricted subset, using a plain (index-less) range scan
        TreeMap<String, Long> expected = new TreeMap<>();
        for (UntypedResultSet.Row row : execute("SELECT category FROM %s WHERE token(pk) > token(17)"))
            expected.merge(row.getString("category"), 1L, Long::sum);
        Object[][] expectedRows = expected.entrySet()
                                          .stream()
                                          .map(e -> row(e.getKey(), e.getValue(), e.getValue(), e.getKey(), e.getKey()))
                                          .toArray(Object[][]::new);

        // Token range restrictions are the only supported WHERE clause: sstable segments partially covered by the
        // range use the per-posting primary key checks, the memtable uses in-memory key filtering
        assertRows(execute(SELECTION + " WHERE token(pk) > token(17) GROUP BY category" + MODE_INDEX), expectedRows);
        assertRows(execute(SELECTION + " WHERE token(pk) > token(17) GROUP BY category" + MODE_ROWS), expectedRows);
    }

    @Test
    public void testEmptyTable()
    {
        createTableAndIndexes();
        assertRows(execute(PUSHDOWN_QUERY));
        assertRows(execute("SELECT count(*) FROM %s GROUP BY category" + MODE_INDEX));
    }

    @Test
    public void testLimitAppliesToGroups()
    {
        createTableAndIndexes();
        List<TestRow> rows = new ArrayList<>();
        insert(rows, 1, 1, "apple");
        insert(rows, 2, 1, "banana");
        insert(rows, 3, 1, "banana");
        flush();
        insert(rows, 4, 1, "cherry");
        insert(rows, 5, 1, "apple");
        insert(rows, 6, 1, "date");

        Object[][] allGroups = expectedGroups(rows, r -> true);
        assertThat(allGroups.length).isEqualTo(4);

        // LIMIT counts groups (in group value order) and the aggregates of the returned groups are complete
        assertRows(execute(SELECTION + " GROUP BY category LIMIT 2" + MODE_INDEX), allGroups[0], allGroups[1]);
        assertRows(execute(SELECTION + " GROUP BY category LIMIT 3" + MODE_INDEX), allGroups[0], allGroups[1], allGroups[2]);
        assertRows(execute(SELECTION + " GROUP BY category LIMIT 10" + MODE_INDEX), allGroups);
    }

    @Test
    public void testMaxGroupsGuardrail()
    {
        createTableAndIndexes();
        List<TestRow> rows = new ArrayList<>();
        for (int i = 0; i < 10; i++)
            insert(rows, i, 0, "cat" + (i % 5)); // 5 distinct groups
        flush();

        // Enough groups allowed: fine
        assertRows(execute(SELECTION + " GROUP BY category" + maxGroupsOptions(5)), expectedGroups(rows, r -> true));

        // Too many groups: clear failure (a LIMIT does not help, the guardrail bounds the scanned groups)
        assertThatThrownBy(() -> execute(SELECTION + " GROUP BY category" + maxGroupsOptions(4)))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("max_groups = 4");
        assertThatThrownBy(() -> execute(SELECTION + " GROUP BY category LIMIT 2" + maxGroupsOptions(4)))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("max_groups = 4");
    }

    @Test
    public void testOptionValidation()
    {
        createTableAndIndexes();
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (1, 1, 'a', 1)");

        // mode 'index' defaults to staleness 'exact' (verified, always exact results), and both stalenesses are
        // valid explicitly
        assertRows(execute(SELECTION + " GROUP BY category WITH aggregation_options = {'mode':'index'}"),
                   row("a", 1L, 1L, "a", "a"));
        assertRows(execute(SELECTION + " GROUP BY category WITH aggregation_options = {'mode':'index', 'staleness':'exact'}"),
                   row("a", 1L, 1L, "a", "a"));

        // max_conflict_rows only applies to mode 'index' with staleness 'exact'
        assertThatThrownBy(() -> execute(SELECTION + " GROUP BY category WITH aggregation_options = {'mode':'rows', 'max_conflict_rows':'10'}"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining(AggregationOptions.MAX_CONFLICT_ROWS_REQUIRES_EXACT_INDEX_ERROR);
        assertThatThrownBy(() -> execute(SELECTION + " GROUP BY category WITH aggregation_options = {'mode':'index', 'staleness':'assume_immutable', 'max_conflict_rows':'10'}"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining(AggregationOptions.MAX_CONFLICT_ROWS_REQUIRES_EXACT_INDEX_ERROR);
        assertThatThrownBy(() -> execute(SELECTION + " GROUP BY category WITH aggregation_options = {'mode':'index', 'max_conflict_rows':'0'}"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("max_conflict_rows");

        // Unknown/invalid option values
        assertThatThrownBy(() -> execute(SELECTION + " GROUP BY category WITH aggregation_options = {'mode':'turbo'}"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("Invalid aggregation_options mode");
        assertThatThrownBy(() -> execute(SELECTION + " GROUP BY category WITH aggregation_options = {'nope':'1'}"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("Unknown aggregation_options key");
        assertThatThrownBy(() -> execute(SELECTION + " GROUP BY category WITH aggregation_options = {'mode':'index', 'staleness':'assume_immutable', 'max_groups':'0'}"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("max_groups");

        // aggregation_options require an indexed GROUP BY
        assertThatThrownBy(() -> execute("SELECT pk, count(*) FROM %s GROUP BY pk" + MODE_INDEX))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining(SelectStatement.AGGREGATION_OPTIONS_WITHOUT_INDEXED_GROUP_BY_ERROR);
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s" + MODE_ROWS))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining(SelectStatement.AGGREGATION_OPTIONS_WITHOUT_INDEXED_GROUP_BY_ERROR);

        // mode 'auto' and mode 'rows' keep the exact row-fed execution
        assertRows(execute(SELECTION + " GROUP BY category WITH aggregation_options = {'mode':'auto'}"),
                   row("a", 1L, 1L, "a", "a"));
        assertRows(execute(ROWS_QUERY), row("a", 1L, 1L, "a", "a"));
    }

    @Test
    public void testUnsupportedQueryShapes()
    {
        createTableAndIndexes();
        execute("INSERT INTO %s (pk, ck, category, vendor, price) VALUES (1, 1, 'a', 'v1', 1)");

        // Aggregates over numeric SAI-indexed columns ARE supported by mode 'index' (via the COLUMN_VALUES forward
        // index / row resolution; see AggregationPushdownMetricsTest for the full coverage). The single row has
        // price = 1 (an int).
        for (String selection : new String[]{ "sum(price)", "avg(price)", "min(price)", "max(price)" })
        {
            assertRows(execute("SELECT category, " + selection + " FROM %s GROUP BY category" + MODE_INDEX),
                       row("a", 1));
        }
        assertRows(execute("SELECT category, count(price) FROM %s GROUP BY category" + MODE_INDEX), row("a", 1L));

        // ... while aggregates over non-numeric columns are not eligible, with an error pointing at mode 'rows'
        assertThatThrownBy(() -> execute("SELECT category, min(vendor) FROM %s GROUP BY category" + MODE_INDEX))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("not eligible")
            .hasMessageContaining("mode 'rows'");
        execute("SELECT category, min(vendor) FROM %s GROUP BY category" + MODE_ROWS);

        // Non-aggregated other columns are not supported either (Mode R returns the first row of each group)
        assertThatThrownBy(() -> execute("SELECT category, pk, count(*) FROM %s GROUP BY category" + MODE_INDEX))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("mode 'index' only supports");

        // WHERE restrictions other than token ranges are not supported by mode 'index'
        assertThatThrownBy(() -> execute(SELECTION + " WHERE vendor = 'v1' GROUP BY category" + MODE_INDEX))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining(SelectStatement.AGGREGATION_PUSHDOWN_RESTRICTIONS_ERROR);
        assertThatThrownBy(() -> execute(SELECTION + " WHERE pk = 1 GROUP BY category" + MODE_INDEX))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining(SelectStatement.AGGREGATION_PUSHDOWN_RESTRICTIONS_ERROR);
        // ... while mode 'rows' supports them
        assertRows(execute(SELECTION + " WHERE vendor = 'v1' GROUP BY category" + MODE_ROWS),
                   row("a", 1L, 1L, "a", "a"));

        // The grouped column must be of a literal type for mode 'index' (numeric kd-tree indexes provide no ordered
        // term enumeration); numeric grouping works with mode 'rows'
        assertThatThrownBy(() -> execute("SELECT price, count(*) FROM %s GROUP BY price" + MODE_INDEX))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("literal type");
        assertRows(execute("SELECT price, count(*) FROM %s GROUP BY price" + MODE_ROWS), row(1, 1L));

        // SELECT JSON is not supported by the pushdown rendering
        assertThatThrownBy(() -> execute("SELECT JSON category, count(*) FROM %s GROUP BY category" + MODE_INDEX))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining(SelectStatement.AGGREGATION_PUSHDOWN_JSON_ERROR);
    }

    @Test
    public void testValidationHardening()
    {
        // Regression tests (review round 2, M4/M5/M6): validation gaps in prepareAggregationPushdown
        createTableAndIndexes();
        execute("INSERT INTO %s (pk, ck, category, vendor, price) VALUES (0, 0, 'a', 'v1', 1)");

        // M4: restrictions nested inside a parenthesized sub-expression must not escape the
        // token-restrictions-only gate (the pushdown scan never consults the row filter)
        assertThatThrownBy(() -> execute(SELECTION +
                                         " WHERE token(pk) > token(0) AND (vendor = 'v1' AND price = 1)" +
                                         " GROUP BY category" + MODE_INDEX))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining(SelectStatement.AGGREGATION_PUSHDOWN_RESTRICTIONS_ERROR);
        assertThatThrownBy(() -> execute(SELECTION +
                                         " WHERE (pk = 1 AND ck = 1) AND (vendor = 'v1' AND price = 1)" +
                                         " GROUP BY category" + MODE_INDEX))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining(SelectStatement.AGGREGATION_PUSHDOWN_RESTRICTIONS_ERROR);

        // M6: SELECT * has an empty selectables list and must be rejected, not accepted with zero outputs
        assertThatThrownBy(() -> execute("SELECT * FROM %s GROUP BY category" + MODE_INDEX))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("mode 'index' only supports");
    }

    @Test
    public void testMaskedColumnsRejected()
    {
        // Regression test (review round 2, M5): the pushdown render path bypasses the selectors that apply
        // dynamic data masking, so masked grouped/metric columns must be rejected for mode 'index'
        DatabaseDescriptor.setDynamicDataMaskingEnabled(true);
        try
        {
            createTableAndIndexes();
            execute("INSERT INTO %s (pk, ck, category, vendor, price) VALUES (0, 0, 'a', 'v1', 1)");

            alterTable("ALTER TABLE %s ALTER category MASKED WITH mask_inner(1, null)");
            assertThatThrownBy(() -> execute(SELECTION + " GROUP BY category" + MODE_INDEX))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("masked column");
            alterTable("ALTER TABLE %s ALTER category DROP MASKED");

            // sanity: unmasked works again
            assertRows(execute(SELECTION + " GROUP BY category" + MODE_INDEX), row("a", 1L, 1L, "a", "a"));

            alterTable("ALTER TABLE %s ALTER price MASKED WITH mask_default()");
            assertThatThrownBy(() -> execute("SELECT category, sum(price) FROM %s GROUP BY category" + MODE_INDEX))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("masked column");
        }
        finally
        {
            DatabaseDescriptor.setDynamicDataMaskingEnabled(false);
        }
    }

    @Test
    public void testAggregationSpecificationSerializationRoundTrip() throws Exception
    {
        createTableAndIndexes();
        TableMetadata metadata = getCurrentColumnFamilyStore().metadata();
        ColumnMetadata column = metadata.getColumn(ColumnIdentifier.getInterned("category", false));
        AggregationSpecification spec =
            AggregationSpecification.aggregateByIndexedColumnPushdownFactory(column, 1234, false, 0).newInstance(QueryOptions.DEFAULT);
        assertThat(spec.kind()).isEqualTo(AggregationSpecification.Kind.AGGREGATE_BY_INDEXED_COLUMN);
        assertThat(spec.isPushdown()).isTrue();
        assertThat(spec.maxGroups()).isEqualTo(1234);
        assertThat(spec.exactStaleness()).isFalse();
        assertThat(spec.groupedColumn()).isEqualTo(column);

        int version = MessagingService.current_version;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            AggregationSpecification.serializer.serialize(spec, out, version);
            assertThat(out.getLength()).isEqualTo(AggregationSpecification.serializer.serializedSize(spec, version));

            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
            {
                AggregationSpecification deserialized = AggregationSpecification.serializer.deserialize(in, version, metadata);
                assertThat(deserialized.kind()).isEqualTo(AggregationSpecification.Kind.AGGREGATE_BY_INDEXED_COLUMN);
                assertThat(deserialized.isPushdown()).isTrue();
                assertThat(deserialized.maxGroups()).isEqualTo(1234);
                assertThat(deserialized.exactStaleness()).isFalse();
                assertThat(deserialized.maxConflictRows()).isEqualTo(0);
                assertThat(deserialized.groupedColumn()).isEqualTo(column);
            }
        }

        // Exact-staleness pushdown specs also round-trip the staleness flag and the conflict rows guardrail
        AggregationSpecification exactSpec =
            AggregationSpecification.aggregateByIndexedColumnPushdownFactory(column, 42, true, 777).newInstance(QueryOptions.DEFAULT);
        assertThat(exactSpec.exactStaleness()).isTrue();
        assertThat(exactSpec.maxConflictRows()).isEqualTo(777);
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            AggregationSpecification.serializer.serialize(exactSpec, out, version);
            assertThat(out.getLength()).isEqualTo(AggregationSpecification.serializer.serializedSize(exactSpec, version));

            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
            {
                AggregationSpecification deserialized = AggregationSpecification.serializer.deserialize(in, version, metadata);
                assertThat(deserialized.isPushdown()).isTrue();
                assertThat(deserialized.maxGroups()).isEqualTo(42);
                assertThat(deserialized.exactStaleness()).isTrue();
                assertThat(deserialized.maxConflictRows()).isEqualTo(777);
            }
        }

        // Non-pushdown specs round-trip unchanged
        AggregationSpecification modeR =
            AggregationSpecification.aggregateByIndexedColumnFactory(column).newInstance(QueryOptions.DEFAULT);
        assertThat(modeR.isPushdown()).isFalse();
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            AggregationSpecification.serializer.serialize(modeR, out, version);
            assertThat(out.getLength()).isEqualTo(AggregationSpecification.serializer.serializedSize(modeR, version));
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
            {
                AggregationSpecification deserialized = AggregationSpecification.serializer.deserialize(in, version, metadata);
                assertThat(deserialized.isPushdown()).isFalse();
            }
        }
    }

    @Test
    public void testLargeNumberOfGroups()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, category text)");
        createIndex("CREATE CUSTOM INDEX ON %s(category) USING 'StorageAttachedIndex'");
        disableCompaction();

        TreeMap<String, Long> expected = new TreeMap<>();
        for (int i = 0; i < 2000; i++)
        {
            String category = String.format("cat%03d", i % 100);
            execute("INSERT INTO %s (pk, category) VALUES (?, ?)", i, category);
            expected.merge(category, 1L, Long::sum);
            if (i % 500 == 499)
                flush();
        }

        Object[][] expectedRows = expected.entrySet()
                                          .stream()
                                          .map(e -> row(e.getKey(), e.getValue()))
                                          .toArray(Object[][]::new);
        assertRows(execute("SELECT category, count(*) FROM %s GROUP BY category" + MODE_INDEX), expectedRows);
    }

    /**
     * A failure while opening the terms scanner throws out of the {@code SegmentTermCountIterator} constructor,
     * before the caller could register the iterator for closing: nothing acquired by the constructor may leak.
     * The per-sstable {@link org.apache.cassandra.index.sai.disk.PrimaryKeyMap} is acquired last (nothing after it
     * can throw), so a terms-scanner failure can no longer strand it; the inputs the terms scanner itself opened
     * before the failure are asserted closed through the {@link IndexFileUtils} tracking override (mirroring
     * {@code ColumnValuesTest#testReaderClosesValuesWhenBitmapOpenFails}).
     */
    @Test
    public void testSegmentIteratorConstructionFailureDoesNotLeak() throws Exception
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, category text)");
        String indexName = createIndex("CREATE CUSTOM INDEX ON %s(category) USING 'StorageAttachedIndex'");
        for (int i = 0; i < 10; i++)
            execute("INSERT INTO %s (pk, category) VALUES (?, ?)", i, "cat" + (i % 3));
        flush();

        IndexContext context = getIndexContext(indexName);
        SSTableIndex sstableIndex = context.getView().getIndexes().iterator().next();
        Segment segment = sstableIndex.getSegments().get(0);

        // A key range that does not fully contain the segment, so that the iterator also opens the per-sstable
        // PrimaryKeyMap (needsKeys == true), like the construction that leaked it before the fix
        AbstractBounds<PartitionPosition> keyRange = new Range<>(new Murmur3Partitioner.LongToken(0).minKeyBound(),
                                                                 new Murmur3Partitioner.LongToken(1).maxKeyBound());

        // Sanity: with these arguments and no fault injection the iterator constructs and closes cleanly
        new GroupScanExecutor.SegmentTermCountIterator(sstableIndex, segment, keyRange, false, new QueryContext(),
                                                       null, null).close();

        // Fail the first input open of the terms scanner: construction fails before anything trackable (or the
        // PrimaryKeyMap, which is acquired after the terms scanner) was acquired
        TrackingIndexFileUtils tracking = expectInjectedConstructionFailure(sstableIndex, segment, keyRange, 1);
        assertThat(tracking.closedFlags).isEmpty();

        // Fail the second input open of the terms scanner: the input opened before the failure must be closed on
        // the way out of the constructor, not leaked
        tracking = expectInjectedConstructionFailure(sstableIndex, segment, keyRange, 2);
        assertThat(tracking.closedFlags).hasSize(1);
        assertThat(tracking.closedFlags.get(0).get())
            .as("the postings input opened before the injected failure must be closed, not leaked")
            .isTrue();
    }

    /**
     * Replica-side re-validation of the segment searcher type (a DDL race may have replaced the grouped column's
     * index since coordinator validation) signals {@link GroupScanExecutor.UnsupportedIndexException}, which the
     * scans convert into the {@link GroupScanExecutor#MARKER_UNSUPPORTED_INDEX} marker row, instead of throwing
     * {@link InvalidRequestException} on the replica read thread (which would surface as an opaque read failure).
     */
    @Test
    public void testNonInvertedSegmentSignalsUnsupportedIndex() throws Exception
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, price int)");
        String indexName = createIndex("CREATE CUSTOM INDEX ON %s(price) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (pk, price) VALUES (1, 10)");
        flush();

        IndexContext context = getIndexContext(indexName);
        SSTableIndex sstableIndex = context.getView().getIndexes().iterator().next();
        Segment segment = sstableIndex.getSegments().get(0); // a numeric (kd-tree) segment, not an inverted index

        AbstractBounds<PartitionPosition> keyRange = new Range<>(new Murmur3Partitioner.LongToken(0).minKeyBound(),
                                                                 new Murmur3Partitioner.LongToken(1).maxKeyBound());
        assertThatThrownBy(() -> new GroupScanExecutor.SegmentTermCountIterator(sstableIndex, segment, keyRange,
                                                                                false, new QueryContext(), null, null))
            .isInstanceOf(GroupScanExecutor.UnsupportedIndexException.class);
    }

    /**
     * The coordinator rejects marker bits it does not know how to interpret instead of silently discarding them:
     * an unknown bit may flag a condition that invalidates the shipped partials (e.g. a newer replica aborted the
     * scan for a reason this coordinator does not know), and ignoring it could surface a partial or empty result
     * as if it were complete.
     */
    @Test
    public void testUnknownMarkerBitsRejected()
    {
        // Every declared marker/tripwire bit is covered by the known mask and passes the strict check
        assertThat(GroupScanExecutor.KNOWN_MARKER_BITS)
            .isEqualTo(GroupScanExecutor.RISK_TOMBSTONES
                       | GroupScanExecutor.RISK_OVERLAPPING_SOURCES
                       | GroupScanExecutor.MARKER_MAX_GROUPS_EXCEEDED
                       | GroupScanExecutor.MARKER_MAX_CONFLICT_ROWS_EXCEEDED
                       | GroupScanExecutor.MARKER_METRIC_COLUMN_VALUES_MISSING
                       | GroupScanExecutor.MARKER_UNSUPPORTED_INDEX
                       | GroupScanExecutor.MARKER_METRIC_INDEX_MISSING);
        GroupScanExecutor.rejectUnknownMarkerBits(GroupScanExecutor.KNOWN_MARKER_BITS,
                                                  GroupScanExecutor.KNOWN_MARKER_BITS);

        // An unknown bit is rejected, also when combined with known bits
        long unknownBit = Long.highestOneBit(GroupScanExecutor.KNOWN_MARKER_BITS) << 1;
        assertThatThrownBy(() -> GroupScanExecutor.rejectUnknownMarkerBits(unknownBit,
                                                                           GroupScanExecutor.KNOWN_MARKER_BITS))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("unknown to this coordinator");
        assertThatThrownBy(() -> GroupScanExecutor.rejectUnknownMarkerBits(
                               GroupScanExecutor.MARKER_MAX_GROUPS_EXCEEDED | unknownBit,
                               GroupScanExecutor.KNOWN_MARKER_BITS))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("unknown to this coordinator");
    }

    /**
     * Constructs a {@code SegmentTermCountIterator} with an {@link IndexFileUtils} override failing the n-th
     * input open and asserts the construction fails with the injected error; returns the override for close-state
     * assertions on the inputs opened before the failure.
     */
    private TrackingIndexFileUtils expectInjectedConstructionFailure(SSTableIndex sstableIndex,
                                                                     Segment segment,
                                                                     AbstractBounds<PartitionPosition> keyRange,
                                                                     int failOnNthOpen)
    {
        TrackingIndexFileUtils tracking = new TrackingIndexFileUtils(failOnNthOpen);
        IndexFileUtils.setOverrideInstance(tracking);
        try
        {
            assertThatThrownBy(() -> new GroupScanExecutor.SegmentTermCountIterator(sstableIndex, segment, keyRange,
                                                                                    false, new QueryContext(),
                                                                                    null, null))
                .isInstanceOf(RuntimeException.class)
                .hasMessage("injected openInput failure");
            return tracking;
        }
        finally
        {
            IndexFileUtils.setOverrideInstance(null);
        }
    }

    /**
     * An {@link IndexFileUtils} override that tracks the close state of every input it opens and fails the n-th
     * open, to exercise the partial-construction cleanup of the segment term-count iterator.
     */
    private static class TrackingIndexFileUtils extends IndexFileUtils
    {
        private final List<AtomicBoolean> closedFlags = new ArrayList<>();
        private final int failOnNthOpen;
        private int opens = 0;

        TrackingIndexFileUtils(int failOnNthOpen)
        {
            super(IndexFileUtils.DEFAULT_WRITER_OPTION);
            this.failOnNthOpen = failOnNthOpen;
        }

        @Override
        public IndexInputReader openInput(FileHandle handle)
        {
            if (++opens == failOnNthOpen)
                throw new RuntimeException("injected openInput failure");
            RandomAccessReader reader = handle.createReader();
            AtomicBoolean closed = new AtomicBoolean();
            closedFlags.add(closed);
            return IndexInputReader.create(reader, () -> closed.set(true));
        }
    }
}
