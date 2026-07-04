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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLStatement;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.aggregation.GroupScanExecutor;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.messages.ResultMessage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the metric-column aggregates of partial-aggregate pushdown ("Mode P"): {@code sum}/{@code avg}/
 * {@code min}/{@code max}/{@code count} over a numeric SAI-indexed column different from the grouped column,
 * computed replica-side by joining each group's postings against the metric column's {@code COLUMN_VALUES}
 * forward index (sstables) or the reconciled rows (memtables and possibly-stale postings).
 * <p>
 * The primary assertion style compares {@code mode:'index'} byte-for-byte with {@code mode:'rows'} (which folds
 * the real rows through the native CQL aggregate functions) so any deviation from native sum/avg/min/max/count
 * semantics fails the tests. Explicit expected values are additionally asserted for the semantically tricky cases
 * (integer-division avg, negative truncation, sum overflow wrap, null metric cells).
 * <p>
 * The suite runs at {@link Version#AGGREGATION_EARLIEST} (GA), the earliest SAI version writing the
 * {@code COLUMN_VALUES} component.
 */
public class AggregationPushdownMetricsTest extends SAITester
{
    private static final String METRIC_SELECTION =
        "SELECT category, count(*), count(price), sum(price), avg(price), min(price), max(price) FROM %s";
    private static final String MODE_EXACT =
        " WITH aggregation_options = {'mode':'index', 'staleness':'exact'}";
    private static final String MODE_IMMUTABLE =
        " WITH aggregation_options = {'mode':'index', 'staleness':'assume_immutable'}";
    private static final String MODE_ROWS =
        " WITH aggregation_options = {'mode':'rows'}";

    @Before
    public void setVersion()
    {
        SAIUtil.setCurrentVersion(Version.AGGREGATION_EARLIEST);
    }

    @After
    public void resetVersion()
    {
        SAIUtil.resetCurrentVersion();
    }

    private void createTableAndIndexes(String priceType)
    {
        createTable("CREATE TABLE %s (pk int, ck int, category text, price " + priceType + ", PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(category) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(price) USING 'StorageAttachedIndex'");
        disableCompaction();
    }

    /**
     * Asserts that the pushdown execution of the given GROUP BY selection agrees byte-for-byte with the row-fed
     * mode 'rows' execution (whose aggregates are computed by the native CQL aggregate functions).
     */
    private void assertAgreesWithModeRows(String selection)
    {
        assertSameResults(selection + " GROUP BY category" + MODE_EXACT,
                          selection + " GROUP BY category" + MODE_ROWS);
    }

    private void assertSameResults(String query, String reference)
    {
        UntypedResultSet actual = execute(query);
        UntypedResultSet expected = execute(reference);

        List<List<ByteBuffer>> actualRows = materialize(actual);
        List<List<ByteBuffer>> expectedRows = materialize(expected);
        assertThat(actualRows)
            .as("'%s' vs '%s'", query, reference)
            .isEqualTo(expectedRows);
    }

    private static List<List<ByteBuffer>> materialize(UntypedResultSet resultSet)
    {
        List<List<ByteBuffer>> rows = new ArrayList<>();
        int columns = resultSet.metadata().size();
        for (UntypedResultSet.Row row : resultSet)
        {
            List<ByteBuffer> values = new ArrayList<>(columns);
            for (int i = 0; i < columns; i++)
            {
                String name = resultSet.metadata().get(i).name.toString();
                values.add(row.has(name) ? row.getBytes(name) : null);
            }
            rows.add(values);
        }
        return rows;
    }

    @Test
    public void testIntMetricThroughWriteLifecycle()
    {
        createTableAndIndexes("int");

        // Memtable only (values read from the reconciled rows: memtables have no COLUMN_VALUES)
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (1, 1, 'a', 10)");
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (2, 1, 'a', 25)");
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (3, 1, 'b', -7)");
        execute("INSERT INTO %s (pk, ck, category) VALUES (4, 1, 'b')"); // null metric cell
        assertAgreesWithModeRows(METRIC_SELECTION);
        assertRows(execute(METRIC_SELECTION + " GROUP BY category" + MODE_EXACT),
                   row("a", 2L, 2L, 35, 17, 10, 25),     // avg(10,25) = 35/2 = 17 (integer division)
                   row("b", 2L, 1L, -7, -7, -7, -7));    // count(*) = 2 but count(price) = 1: null metric cell

        // Flushed to a single sstable (values read from COLUMN_VALUES)
        flush();
        assertAgreesWithModeRows(METRIC_SELECTION);
        assertRows(execute(METRIC_SELECTION + " GROUP BY category" + MODE_EXACT),
                   row("a", 2L, 2L, 35, 17, 10, 25),
                   row("b", 2L, 1L, -7, -7, -7, -7));

        // Mixed memtable + sstable, with negatives and extremes
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (5, 1, 'a', ?)", Integer.MIN_VALUE);
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (6, 1, 'c', ?)", Integer.MAX_VALUE);
        assertAgreesWithModeRows(METRIC_SELECTION);

        // Multiple sstables with overlapping groups
        flush();
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (7, 1, 'c', 1)");
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (8, 1, 'a', 3)");
        flush();
        assertAgreesWithModeRows(METRIC_SELECTION);

        // Compacted to a single sstable
        compact();
        assertAgreesWithModeRows(METRIC_SELECTION);
    }

    @Test
    public void testMetricTypes()
    {
        // For every eligible fixed-width numeric type: memtable, flushed, multi-sstable and compacted agreement
        // with the native aggregates. Floating point test values are exactly representable (multiples of 0.25),
        // so the compensated partial summation must match the native fold bit-for-bit. tinyint/smallint are NOT in
        // this list: they have no fixed value length, so they are excluded from COLUMN_VALUES eligibility (see
        // TypeUtil.fixedSizeOf and the validation matrix test).
        for (String type : new String[]{ "int", "bigint", "float", "double" })
        {
            createTableAndIndexes(type);
            for (int i = 0; i < 30; i++)
            {
                String value = type.equals("float") || type.equals("double")
                               ? String.valueOf((i - 15) * 0.25)
                               : String.valueOf(i - 15);
                execute("INSERT INTO %s (pk, ck, category, price) VALUES (?, ?, ?, " + value + ")",
                        i, 0, "cat" + (i % 3));
            }
            execute("INSERT INTO %s (pk, ck, category) VALUES (100, 0, 'cat0')"); // null metric
            assertAgreesWithModeRows(METRIC_SELECTION);
            flush();
            assertAgreesWithModeRows(METRIC_SELECTION);
            for (int i = 30; i < 45; i++)
            {
                String value = type.equals("float") || type.equals("double")
                               ? String.valueOf(i * 0.5)
                               : String.valueOf(i);
                execute("INSERT INTO %s (pk, ck, category, price) VALUES (?, ?, ?, " + value + ")",
                        i, 0, "cat" + (i % 4));
            }
            flush();
            assertAgreesWithModeRows(METRIC_SELECTION);
            compact();
            assertAgreesWithModeRows(METRIC_SELECTION);
        }
    }

    @Test
    public void testTimestampMetricMinMaxCount()
    {
        // timestamp is COLUMN_VALUES-eligible for min/max/count but has no native sum/avg
        createTableAndIndexes("timestamp");
        for (int i = 0; i < 20; i++)
            execute("INSERT INTO %s (pk, ck, category, price) VALUES (?, ?, ?, ?)",
                    i, 0, "cat" + (i % 3), (long) (i * 86_400_000L));
        execute("INSERT INTO %s (pk, ck, category) VALUES (100, 0, 'cat0')");
        flush();

        String selection = "SELECT category, count(*), count(price), min(price), max(price) FROM %s";
        assertAgreesWithModeRows(selection);

        // sum over a timestamp has no native signature: the function resolution itself rejects it (before the
        // pushdown validation is even reached), for mode 'index' and mode 'rows' alike
        assertThatThrownBy(() -> execute("SELECT category, sum(price) FROM %s GROUP BY category" + MODE_EXACT))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("sum");
        assertThatThrownBy(() -> execute("SELECT category, sum(price) FROM %s GROUP BY category" + MODE_ROWS))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("sum");
    }

    @Test
    public void testAvgIntegerDivisionSemantics()
    {
        createTableAndIndexes("int");

        // Positive truncation: avg(1, 2) = 3/2 = 1
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (1, 1, 'pos', 1)");
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (2, 1, 'pos', 2)");
        // Negative truncation toward zero: avg(-3, -4) = -7/2 = -3 (not -4)
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (3, 1, 'neg', -3)");
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (4, 1, 'neg', -4)");
        // All-null metric: native avg returns 0 (and sum returns 0, min/max return null)
        execute("INSERT INTO %s (pk, ck, category) VALUES (5, 1, 'nul')");
        flush();

        assertAgreesWithModeRows(METRIC_SELECTION);
        assertRows(execute(METRIC_SELECTION + " GROUP BY category" + MODE_EXACT),
                   row("neg", 2L, 2L, -7, -3, -4, -3),
                   row("nul", 1L, 0L, 0, 0, null, null),
                   row("pos", 2L, 2L, 3, 1, 1, 2));
    }

    @Test
    public void testBigintSumOverflowWrapsLikeNativeSum()
    {
        createTableAndIndexes("bigint");
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (1, 1, 'a', ?)", Long.MAX_VALUE);
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (2, 1, 'a', ?)", 2L);
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (3, 1, 'b', ?)", Long.MIN_VALUE);
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (4, 1, 'b', ?)", -10L);
        flush();

        // Native sum(bigint) wraps on overflow (LongSumAggregate); the exact-sum partials must render the same
        // wrapped value, while avg (computed from the exact sum, like AvgAggregate's BigInteger fallback) does not
        // wrap.
        assertAgreesWithModeRows(METRIC_SELECTION);
        assertRows(execute("SELECT category, sum(price), avg(price) FROM %s GROUP BY category" + MODE_EXACT),
                   row("a", Long.MAX_VALUE + 2L, (Long.MAX_VALUE / 2L) + 1L),
                   row("b", Long.MIN_VALUE - 10L, Long.MIN_VALUE / 2L - 5L));
    }

    @Test
    public void testMultipleMetricColumns()
    {
        SAIUtil.setCurrentVersion(Version.AGGREGATION_EARLIEST);
        createTable("CREATE TABLE %s (pk int, ck int, category text, price int, qty bigint, ratio double, " +
                    "PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(category) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(price) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(qty) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(ratio) USING 'StorageAttachedIndex'");
        disableCompaction();

        for (int i = 0; i < 25; i++)
            execute("INSERT INTO %s (pk, ck, category, price, qty, ratio) VALUES (?, ?, ?, ?, ?, ?)",
                    i, 0, "cat" + (i % 3), i * 3, (long) i * 1_000_000_000L, i * 0.5);
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (100, 0, 'cat1', 7)"); // null qty/ratio
        flush();
        for (int i = 25; i < 35; i++)
            execute("INSERT INTO %s (pk, ck, category, price, qty, ratio) VALUES (?, ?, ?, ?, ?, ?)",
                    i, 0, "cat" + (i % 4), -i, (long) -i, -i * 0.25);

        String selection = "SELECT category, count(*), sum(price), avg(price), min(price), max(price), " +
                           "sum(qty), avg(qty), count(qty), sum(ratio), avg(ratio), min(ratio), max(ratio) FROM %s";
        assertSameResults(selection + " GROUP BY category" + MODE_EXACT,
                          selection + " GROUP BY category" + MODE_ROWS);
    }

    @Test
    public void testMultiSegmentSSTables()
    {
        long previous = SegmentBuilder.updateLastValidSegmentRowId(7);
        try
        {
            createTableAndIndexes("int");
            for (int i = 0; i < 40; i++)
                execute("INSERT INTO %s (pk, ck, category, price) VALUES (?, ?, ?, ?)", i, 0, "cat" + (i % 5), i * 11);
            flush();
            for (int i = 40; i < 80; i++)
                execute("INSERT INTO %s (pk, ck, category, price) VALUES (?, ?, ?, ?)", i, 0, "cat" + (i % 7), -i);
            flush();
            for (int i = 80; i < 100; i++)
                execute("INSERT INTO %s (pk, ck, category, price) VALUES (?, ?, ?, ?)", i, 0, "cat" + (i % 3), i);

            assertAgreesWithModeRows(METRIC_SELECTION);

            flush();
            compact();
            assertAgreesWithModeRows(METRIC_SELECTION);
        }
        finally
        {
            SegmentBuilder.updateLastValidSegmentRowId(previous);
        }
    }

    /**
     * THE critical exactness case: a row's metric value changes between sstables (the grouped column posting stays
     * in the older sstable only), leaving a stale COLUMN_VALUES entry in the older segment. Exact mode must detect
     * the conflict (a newer source may contain the partition) and aggregate the newest value from the reconciled
     * row.
     */
    @Test
    public void testStaleMetricValuesAcrossSSTablesExactMode()
    {
        createTableAndIndexes("int");
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (1, 1, 'a', 10)");
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (2, 1, 'a', 20)");
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (3, 1, 'b', 30)");
        flush();

        // Metric-only overwrite in a second sstable: the category posting for pk=1 exists only in sstable 1, whose
        // COLUMN_VALUES still stores price=10
        execute("UPDATE %s SET price = 1000 WHERE pk = 1 AND ck = 1");
        flush();

        long conflictRowsBefore = GroupScanExecutor.conflictRowsResolved();
        assertAgreesWithModeRows(METRIC_SELECTION);
        assertRows(execute("SELECT category, sum(price), max(price) FROM %s GROUP BY category" + MODE_EXACT),
                   row("a", 1020, 1000), // 1000 + 20: the stale 10 must not be used
                   row("b", 30, 30));
        assertThat(GroupScanExecutor.conflictRowsResolved()).isGreaterThan(conflictRowsBefore);

        // Metric-only overwrite still in the memtable: same requirement
        execute("UPDATE %s SET price = 5000 WHERE pk = 2 AND ck = 1");
        assertAgreesWithModeRows(METRIC_SELECTION);
        assertRows(execute("SELECT category, sum(price), max(price) FROM %s GROUP BY category" + MODE_EXACT),
                   row("a", 6000, 5000),
                   row("b", 30, 30));

        // A metric set to null in a newer sstable must remove the value from the aggregates
        execute("UPDATE %s SET price = null WHERE pk = 3 AND ck = 1");
        flush();
        assertAgreesWithModeRows(METRIC_SELECTION);
        assertRows(execute("SELECT category, count(*), count(price), sum(price) FROM %s GROUP BY category" + MODE_EXACT),
                   row("a", 2L, 2L, 6000),
                   row("b", 1L, 0L, 0));

        // Compaction reconciles everything into clean COLUMN_VALUES again
        compact();
        assertAgreesWithModeRows(METRIC_SELECTION);
    }

    /**
     * Randomized ground-truth equivalence for the batched sequential COLUMN_VALUES scan (opensearch-catchup
     * PERF-FU2): {@code mode:'index'} (exact staleness) must agree byte-for-byte with {@code mode:'rows'} AND
     * with per-group {@code ALLOW FILTERING} native aggregates, over a corpus with null-bearing metric cells,
     * across memtable/flushed/multi-sstable/compacted states, with overwrites and deletes forcing the
     * conflict-diversion paths. Each group holds well over {@code SegmentTermCountIterator#METRIC_BATCH_SIZE}
     * rows, so the per-term metric fold crosses batch boundaries.
     */
    @Test
    public void testRandomizedEquivalenceIntMetric()
    {
        randomizedEquivalence("int",
                              random -> Integer.toString(random.nextInt(200_001) - 100_000));
    }

    @Test
    public void testRandomizedEquivalenceDoubleMetric()
    {
        // multiples of 0.25 stay exactly representable, so the compensated partial sums must match the native
        // fold bit-for-bit (see the class javadoc of GroupMetrics on float summation)
        randomizedEquivalence("double",
                              random -> Double.toString((random.nextInt(4_001) - 2_000) / 4.0));
    }

    private void randomizedEquivalence(String priceType, java.util.function.Function<java.util.Random, String> priceGenerator)
    {
        long seed = System.nanoTime();
        java.util.Random random = new java.util.Random(seed);
        createTableAndIndexes(priceType);

        String[] categories = { "a", "b", "c" };
        int numRows = 4_000; // > 3 * METRIC_BATCH_SIZE, so per-group folds cross batch boundaries

        // phase 1: memtable only
        for (int pk = 0; pk < numRows / 2; pk++)
            insertRandomRow(random, pk, categories, priceGenerator);
        assertAllPathsAgree(categories, seed);

        // phase 2: flushed + fresh memtable rows
        flush();
        for (int pk = numRows / 2; pk < numRows; pk++)
            insertRandomRow(random, pk, categories, priceGenerator);
        assertAllPathsAgree(categories, seed);

        // phase 3: two sstables with overwrites (group and metric changes) and deletes across the boundary
        flush();
        for (int pk = 0; pk < numRows; pk++)
        {
            int action = random.nextInt(10);
            if (action < 2)
                insertRandomRow(random, pk, categories, priceGenerator); // overwrite
            else if (action == 9)
                execute("DELETE FROM %s WHERE pk = ? AND ck = 1", pk);
        }
        assertAllPathsAgree(categories, seed);

        // phase 4: the overwrites/deletes flushed (stale postings and values in older sstables)
        flush();
        assertAllPathsAgree(categories, seed);

        // phase 5: compacted back to a single clean sstable
        compact();
        assertAllPathsAgree(categories, seed);
    }

    private void insertRandomRow(java.util.Random random, int pk, String[] categories, java.util.function.Function<java.util.Random, String> priceGenerator)
    {
        String category = categories[random.nextInt(categories.length)];
        if (random.nextInt(100) < 15)
            execute("INSERT INTO %s (pk, ck, category) VALUES (?, 1, ?)", pk, category); // null metric cell
        else
            execute("INSERT INTO %s (pk, ck, category, price) VALUES (?, 1, ?, " + priceGenerator.apply(random) + ')', pk, category);
    }

    /**
     * Asserts that {@code mode:'index'} agrees byte-for-byte with {@code mode:'rows'} and, per group, with the
     * native aggregates computed by a plain {@code ALLOW FILTERING} query (a path with no Mode P machinery at
     * all).
     */
    private void assertAllPathsAgree(String[] categories, long seed)
    {
        assertAgreesWithModeRows(METRIC_SELECTION);

        UntypedResultSet pushdown = execute(METRIC_SELECTION + " GROUP BY category" + MODE_EXACT);
        List<List<ByteBuffer>> pushdownRows = materialize(pushdown);
        java.util.Set<String> seenCategories = new java.util.HashSet<>();
        for (UntypedResultSet.Row row : pushdown)
            seenCategories.add(row.getString("category"));

        for (String category : categories)
        {
            UntypedResultSet filtering = execute(
                "SELECT count(*), count(price), sum(price), avg(price), min(price), max(price) FROM %s" +
                " WHERE category = ? ALLOW FILTERING", category);
            List<ByteBuffer> filteringRow = materialize(filtering).get(0);
            long filteringCount = org.apache.cassandra.db.marshal.LongType.instance.compose(filteringRow.get(0));

            if (!seenCategories.contains(category))
            {
                assertThat(filteringCount).as("seed %d: group '%s' missing from pushdown", seed, category).isEqualTo(0L);
                continue;
            }

            List<ByteBuffer> pushdownRow = null;
            for (List<ByteBuffer> candidate : pushdownRows)
            {
                if (org.apache.cassandra.db.marshal.UTF8Type.instance.compose(candidate.get(0)).equals(category))
                {
                    pushdownRow = candidate;
                    break;
                }
            }
            assertThat(pushdownRow).as("seed %d: group '%s'", seed, category).isNotNull();
            // pushdown row: [category, count(*), count(price), sum, avg, min, max]; filtering row: the same
            // aggregates without the leading category column
            assertThat(pushdownRow.subList(1, pushdownRow.size()))
                .as("seed %d: mode 'index' vs ALLOW FILTERING for group '%s'", seed, category)
                .isEqualTo(filteringRow);
        }
    }

    /**
     * Metrics under {@code staleness:'assume_immutable'}: allowed, exact for append-only data, and subject to the
     * same documented over-count caveat as the counts when the assertion is violated (stale sstable postings are
     * aggregated with their stale COLUMN_VALUES values).
     */
    @Test
    public void testMetricsUnderAssumeImmutable()
    {
        createTableAndIndexes("int");
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (1, 1, 'a', 10)");
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (2, 1, 'a', 20)");
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (3, 1, 'b', 5)");

        // Append-only: exact in the memtable, after flushing, and with multiple sstables
        assertSameResults(METRIC_SELECTION + " GROUP BY category" + MODE_IMMUTABLE,
                          METRIC_SELECTION + " GROUP BY category" + MODE_ROWS);
        flush();
        assertSameResults(METRIC_SELECTION + " GROUP BY category" + MODE_IMMUTABLE,
                          METRIC_SELECTION + " GROUP BY category" + MODE_ROWS);
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (4, 1, 'b', 40)");
        flush();
        assertSameResults(METRIC_SELECTION + " GROUP BY category" + MODE_IMMUTABLE,
                          METRIC_SELECTION + " GROUP BY category" + MODE_ROWS);

        // Violating the assertion: moving pk=1 to another group leaves its stale posting (and stale price) under
        // 'a', so sum('a') over-counts the stale 10, exactly like count(*) over-counts the stale row
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (1, 1, 'moved', 999)");
        flush();
        assertRows(execute("SELECT category, count(*), sum(price) FROM %s GROUP BY category" + MODE_IMMUTABLE),
                   row("a", 2L, 30),          // stale posting for pk=1 with its stale price=10
                   row("b", 2L, 45),
                   row("moved", 1L, 999));
        // ... while exact mode stays correct
        assertRows(execute("SELECT category, count(*), sum(price) FROM %s GROUP BY category" + MODE_EXACT),
                   row("a", 1L, 20),
                   row("b", 2L, 45),
                   row("moved", 1L, 999));
    }

    @Test
    public void testDistributedReadPathWithMetrics()
    {
        createTableAndIndexes("int");
        for (int i = 0; i < 12; i++)
            execute("INSERT INTO %s (pk, ck, category, price) VALUES (?, ?, ?, ?)", i, 0, "cat" + (i % 3), i * 7);
        flush();
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (0, 0, 'cat1', -100)"); // overwrite in memtable

        // The distributed (StorageProxy) path serializes the metric columns in the pushdown specification, the
        // synthetic metric blob columns in the response rows, and reduces the partials at the coordinator
        ClientState state = ClientState.forInternalCalls();
        QueryState queryState = new QueryState(state);
        String query = formatQuery(METRIC_SELECTION + " GROUP BY category" + MODE_EXACT);
        CQLStatement statement = QueryProcessor.parseStatement(query, queryState.getClientState());
        statement.validate(queryState.getClientState());
        QueryOptions options = QueryOptions.forInternalCalls(Collections.emptyList());
        options.updateConsistency(ConsistencyLevel.ONE);
        ResultMessage.Rows rows = (ResultMessage.Rows) statement.execute(queryState, options, Dispatcher.RequestTime.forImmediateExecution());

        List<List<ByteBuffer>> distributed = materialize(UntypedResultSet.create(rows.result));
        List<List<ByteBuffer>> reference = materialize(execute(METRIC_SELECTION + " GROUP BY category" + MODE_ROWS));
        assertThat(distributed).isEqualTo(reference);
    }

    @Test
    public void testValidationMatrix()
    {
        SAIUtil.setCurrentVersion(Version.AGGREGATION_EARLIEST);
        createTable("CREATE TABLE %s (pk int, ck int, category text, price int, unindexed int, dec decimal, " +
                    "vint varint, tiny tinyint, notes text, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(category) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(price) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(dec) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(vint) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(tiny) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(notes) USING 'StorageAttachedIndex' " +
                    "WITH OPTIONS = {'index_analyzer': 'standard'}");
        disableCompaction();
        execute("INSERT INTO %s (pk, ck, category, price, unindexed, dec, vint, tiny, notes) " +
                "VALUES (1, 1, 'a', 1, 1, 1.5, 10, 3, 'hello world')");

        // Metric column without a SAI index: clear error naming the requirement
        assertThatThrownBy(() -> execute("SELECT category, sum(unindexed) FROM %s GROUP BY category" + MODE_EXACT))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("SAI index")
            .hasMessageContaining("unindexed");

        // decimal, varint and tinyint metrics: excluded from COLUMN_VALUES eligibility (decimal/varint have lossy
        // truncated index encodings, tinyint has no fixed value length)
        for (String col : new String[]{ "dec", "vint", "tiny" })
        {
            assertThatThrownBy(() -> execute("SELECT category, sum(" + col + ") FROM %s GROUP BY category" + MODE_EXACT))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("not eligible")
                .hasMessageContaining(col);
        }

        // Analyzed (literal) metric column: not eligible either
        assertThatThrownBy(() -> execute("SELECT category, min(notes) FROM %s GROUP BY category" + MODE_EXACT))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("not eligible")
            .hasMessageContaining("notes");

        // ... and all of the above are supported by mode 'rows'
        execute("SELECT category, sum(unindexed), sum(dec), sum(vint), sum(tiny), min(notes) FROM %s GROUP BY category" + MODE_ROWS);
    }

    /**
     * Metric indexes whose segments predate {@link Version#AGGREGATION_EARLIEST} carry no {@code COLUMN_VALUES}
     * component, so index-fed metric aggregation over their sstables is impossible: the query must fail with a
     * clear error naming the version requirement (while memtable-only data, which never uses {@code COLUMN_VALUES},
     * still works).
     */
    @Test
    public void testPreAggregationVersionIndexIsRejected()
    {
        SAIUtil.setCurrentVersion(Version.LATEST); // FA, the latest pre-GA version: no COLUMN_VALUES
        createTableAndIndexes("int");

        execute("INSERT INTO %s (pk, ck, category, price) VALUES (1, 1, 'a', 10)");
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (2, 1, 'a', 20)");

        // Memtable-only: metric values come from the rows, no COLUMN_VALUES needed
        assertRows(execute("SELECT category, sum(price) FROM %s GROUP BY category" + MODE_EXACT), row("a", 30));

        // Once flushed, the FA segments carry no COLUMN_VALUES: clear error naming the requirement
        flush();
        assertThatThrownBy(() -> execute("SELECT category, sum(price) FROM %s GROUP BY category" + MODE_EXACT))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("COLUMN_VALUES")
            .hasMessageContaining(Version.AGGREGATION_EARLIEST.toString())
            .hasMessageContaining("price");

        // Count-only pushdown (no metric columns) still works over FA segments
        assertRows(execute("SELECT category, count(*) FROM %s GROUP BY category" + MODE_EXACT), row("a", 2L));

        // ... and mode 'rows' is unaffected
        assertRows(execute("SELECT category, sum(price) FROM %s GROUP BY category" + MODE_ROWS), row("a", 30));
    }

    @Test
    public void testMetricsSpecificationSerializationRoundTrip() throws Exception
    {
        createTableAndIndexes("int");
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (1, 1, 'a', 1)");

        var metadata = getCurrentColumnFamilyStore().metadata();
        var category = metadata.getColumn(org.apache.cassandra.cql3.ColumnIdentifier.getInterned("category", false));
        var price = metadata.getColumn(org.apache.cassandra.cql3.ColumnIdentifier.getInterned("price", false));

        var spec = org.apache.cassandra.db.aggregation.AggregationSpecification
                   .aggregateByIndexedColumnPushdownFactory(category, List.of(price), 100, true, 200)
                   .newInstance(QueryOptions.DEFAULT);
        assertThat(spec.metricColumns()).containsExactly(price);

        int version = org.apache.cassandra.net.MessagingService.current_version;
        try (var out = new org.apache.cassandra.io.util.DataOutputBuffer())
        {
            org.apache.cassandra.db.aggregation.AggregationSpecification.serializer.serialize(spec, out, version);
            assertThat(out.getLength())
                .isEqualTo(org.apache.cassandra.db.aggregation.AggregationSpecification.serializer.serializedSize(spec, version));
            try (var in = new org.apache.cassandra.io.util.DataInputBuffer(out.buffer(), false))
            {
                var deserialized = org.apache.cassandra.db.aggregation.AggregationSpecification.serializer.deserialize(in, version, metadata);
                assertThat(deserialized.isPushdown()).isTrue();
                assertThat(deserialized.metricColumns()).containsExactly(price);
                assertThat(deserialized.maxGroups()).isEqualTo(100);
                assertThat(deserialized.exactStaleness()).isTrue();
                assertThat(deserialized.maxConflictRows()).isEqualTo(200);
            }
        }
    }

    @Test
    public void testSelectStatementErrorConstantsUsed()
    {
        // Guard against silent renames of the error constants asserted by hasMessageContaining above
        assertThat(SelectStatement.AGGREGATION_PUSHDOWN_METRIC_NOT_INDEXED_ERROR).contains("SAI index");
        assertThat(SelectStatement.AGGREGATION_PUSHDOWN_METRIC_TYPE_ERROR).contains("not eligible");
        assertThat(SelectStatement.AGGREGATION_PUSHDOWN_METRIC_SUM_TYPE_ERROR).contains("sum() and avg()");
        assertThat(SelectStatement.AGGREGATION_PUSHDOWN_METRIC_NON_REGULAR_ERROR).contains("not a regular column");
        assertThat(SelectStatement.AGGREGATION_PUSHDOWN_METRIC_NOT_QUERYABLE_ERROR).contains("not queryable yet");
        assertThat(GroupScanExecutor.METRIC_COLUMN_VALUES_REQUIRED_ERROR).contains("COLUMN_VALUES");
        assertThat(GroupScanExecutor.METRIC_INDEX_REQUIRED_ERROR).contains("queryable SAI index");
    }

    /**
     * THE view-drift exactness case: the group view is captured before the metric columns' views, and a compaction
     * completing between the two captures replaces the group view's sstables with a new one. The group scan then
     * walks the old sstables' postings, but the metric views only know the compaction result, so a per-sstable
     * lookup by the old sstables finds nothing; treating that as "no indexed values" would silently aggregate every
     * metric of every row of those sstables as null (count(*) stays right, sum/avg/min/max/count(col) all wrong).
     * The uncovered sstables' postings must instead be diverted to the reconciled-row resolution path.
     */
    @Test
    public void testCompactionBetweenGroupAndMetricViewCapturesExact()
    {
        assertCompactionBetweenViewCapturesIsExact(MODE_EXACT);
    }

    /** Same drift scenario under staleness 'assume_immutable' (no staleness sink exists to reuse). */
    @Test
    public void testCompactionBetweenGroupAndMetricViewCapturesAssumeImmutable()
    {
        assertCompactionBetweenViewCapturesIsExact(MODE_IMMUTABLE);
    }

    private void assertCompactionBetweenViewCapturesIsExact(String mode)
    {
        createTableAndIndexes("int");
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (1, 1, 'a', 10)");
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (2, 1, 'a', 20)");
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (3, 1, 'b', 5)");
        flush();
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (4, 1, 'b', 40)");
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (5, 1, 'a', 30)");
        flush();
        assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(2);

        // Compact the two sstables into one from within the scan, after the group view was captured and before the
        // metric views are (the hook runs exactly between the two captures)
        GroupScanExecutor.setAfterStalenessAnalysisHook(this::compact);
        try
        {
            assertRows(execute(METRIC_SELECTION + " GROUP BY category" + mode),
                       row("a", 3L, 3L, 60, 20, 10, 30),
                       row("b", 2L, 2L, 45, 22, 5, 40));
        }
        finally
        {
            GroupScanExecutor.setAfterStalenessAnalysisHook(null);
        }
        // The compaction must really have run inside the capture window for the scenario to be exercised
        assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(1);

        assertAgreesWithModeRows(METRIC_SELECTION);
    }

    /**
     * A metric column whose single SAI index is not queryable (its initial build is still running or has failed)
     * has {@code COLUMN_VALUES} coverage for an unknown subset of the sstables: reading it would silently aggregate
     * the unbuilt rows' metric values as null. Both resolution sides must refuse it with a clear error: the
     * replica-side metric join (reached here through the cached prepared statement, which skips coordinator
     * validation, exactly like a replica whose build lags the coordinator's) and coordinator preparation (reached
     * through a freshly prepared statement).
     */
    @Test
    public void testNonQueryableMetricIndexFailsClearly()
    {
        createTableAndIndexes("int");
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (1, 1, 'a', 10)");
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (2, 1, 'a', 20)");
        flush();

        String query = "SELECT category, sum(price) FROM %s GROUP BY category" + MODE_EXACT;
        // Executes and caches the internal prepared statement while the index is queryable
        assertRows(execute(query), row("a", 30));

        SecondaryIndexManager indexManager = getCurrentColumnFamilyStore().indexManager;
        Index priceIndex = indexManager.listIndexes()
                                       .stream()
                                       .filter(index -> index.getIndexMetadata().name.contains("price"))
                                       .findFirst()
                                       .orElseThrow();
        indexManager.makeIndexNonQueryable(priceIndex, Index.Status.FULL_REBUILD_STARTED);
        try
        {
            // Replica side: the cached statement bypasses coordinator validation; the metric join must refuse the
            // non-queryable index and ship the marker instead of silently aggregating nulls
            assertThatThrownBy(() -> execute(query))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("queryable SAI index")
                .hasMessageContaining("price");

            // Coordinator side: a freshly prepared statement (different query string) fails validation with the
            // clear not-queryable error
            assertThatThrownBy(() -> execute(query + " "))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("not queryable yet")
                .hasMessageContaining("price");
        }
        finally
        {
            indexManager.makeIndexQueryable(priceIndex, Index.Status.BUILD_SUCCEEDED);
        }

        // Once queryable again, both paths recover
        assertRows(execute(query), row("a", 30));
    }

    /**
     * A column may carry several SAI indexes (a plain one and an {@code index_analyzer} twin, which on a numeric
     * column downgrades to a no-op analyzer but is still a separate index). The metric resolution must not pick
     * whatever twin is listed first: it must pick a queryable, COLUMN_VALUES-eligible one on both sides, whichever
     * of the twins that is.
     */
    @Test
    public void testTwinMetricIndexesResolveToQueryableOne()
    {
        createTableAndIndexes("int");
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (1, 1, 'a', 10)");
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (2, 1, 'a', 20)");
        flush();

        // The analyzer twin: legal on a numeric column (the analyzer downgrades to NoOpAnalyzer with a warning)
        createIndex("CREATE CUSTOM INDEX ON %s(price) USING 'StorageAttachedIndex' " +
                    "WITH OPTIONS = {'index_analyzer': 'standard'}");

        String query = "SELECT category, sum(price), min(price) FROM %s GROUP BY category" + MODE_EXACT;
        assertRows(execute(query), row("a", 30, 10));

        SecondaryIndexManager indexManager = getCurrentColumnFamilyStore().indexManager;
        List<Index> priceIndexes = indexManager.listIndexes()
                                               .stream()
                                               .filter(index -> index.getIndexMetadata().name.contains("price"))
                                               .collect(java.util.stream.Collectors.toList());
        assertThat(priceIndexes).hasSize(2);

        // Whichever single twin is non-queryable, the resolution must skip it and use the queryable one
        for (Index nonQueryable : priceIndexes)
        {
            indexManager.makeIndexNonQueryable(nonQueryable, Index.Status.FULL_REBUILD_STARTED);
            try
            {
                assertRows(execute(query), row("a", 30, 10));
            }
            finally
            {
                indexManager.makeIndexQueryable(nonQueryable, Index.Status.BUILD_SUCCEEDED);
            }
        }

        // With both twins non-queryable there is nothing eligible left: clear error, not silent nulls
        priceIndexes.forEach(index -> indexManager.makeIndexNonQueryable(index, Index.Status.FULL_REBUILD_STARTED));
        try
        {
            assertThatThrownBy(() -> execute(query))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("queryable");
        }
        finally
        {
            priceIndexes.forEach(index -> indexManager.makeIndexQueryable(index, Index.Status.BUILD_SUCCEEDED));
        }
        assertRows(execute(query), row("a", 30, 10));
    }

    /**
     * Static and primary key metric columns have no per-row regular cells, so the row-fed resolution path would
     * silently aggregate them as null: they must be rejected with a clear error (mode 'rows' supports them).
     */
    @Test
    public void testNonRegularMetricColumnsRejected()
    {
        SAIUtil.setCurrentVersion(Version.AGGREGATION_EARLIEST);
        createTable("CREATE TABLE %s (pk int, ck int, category text, price int static, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(category) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(price) USING 'StorageAttachedIndex'");
        disableCompaction();
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (1, 1, 'a', 10)");
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (2, 1, 'a', 20)");
        flush();

        // Static metric column: clear rejection (the group postings walk regular rows, whose getCell(price) is
        // always null for a static column)
        for (String aggregate : new String[]{ "sum(price)", "avg(price)", "min(price)", "max(price)", "count(price)" })
        {
            assertThatThrownBy(() -> execute("SELECT category, " + aggregate + " FROM %s GROUP BY category" + MODE_EXACT))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("not a regular column")
                .hasMessageContaining("price");
        }

        // Primary key metric columns: same rejection
        assertThatThrownBy(() -> execute("SELECT category, sum(pk) FROM %s GROUP BY category" + MODE_EXACT))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("not a regular column")
            .hasMessageContaining("pk");
        assertThatThrownBy(() -> execute("SELECT category, max(ck) FROM %s GROUP BY category" + MODE_EXACT))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("not a regular column")
            .hasMessageContaining("ck");

        // ... while mode 'rows' supports them all
        assertRows(execute("SELECT category, sum(price), sum(pk), max(ck) FROM %s GROUP BY category" + MODE_ROWS),
                   row("a", 30, 3, 1));
    }
}
