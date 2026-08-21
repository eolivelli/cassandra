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
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Predicate;

import org.junit.Test;

import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.aggregation.AggregationSpecification;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientWarn;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for GROUP BY on a SAI indexed non-primary-key column ("Mode R" index-assisted aggregation:
 * the index streams the matching rows ordered by the grouped column value and the coordinator folds
 * them into groups on value boundaries).
 * <p>
 * Note on semantics: rows without a value for the grouped column do not appear in the results, since
 * they have no entry in the index (the same way they would not be returned by an {@code ORDER BY} on
 * the indexed column).
 */
public class GroupByIndexedColumnTest extends SAITester
{
    /** A row of the test data set: (pk, ck, category, price). */
    private static final class TestRow
    {
        final int pk;
        final int ck;
        final String category;
        final Integer price;

        TestRow(int pk, int ck, String category, Integer price)
        {
            this.pk = pk;
            this.ck = ck;
            this.category = category;
            this.price = price;
        }
    }

    /** Aggregates computed manually as ground truth. */
    private static final class Aggregates
    {
        long countStar;
        long countPrice;
        Integer min;
        Integer max;
        int sum;

        void add(Integer price)
        {
            countStar++;
            if (price != null)
            {
                countPrice++;
                sum += price;
                min = min == null ? price : Math.min(min, price);
                max = max == null ? price : Math.max(max, price);
            }
        }

        /** Cassandra's avg(int) semantics: integer division over the non-null values, 0 when there are none. */
        int avg()
        {
            return countPrice == 0 ? 0 : sum / (int) countPrice;
        }
    }

    private static final String AGGREGATION_QUERY =
        "SELECT category, count(*), count(price), min(price), max(price), sum(price), avg(price) FROM %s";

    private void createTableAndIndexes()
    {
        createTable("CREATE TABLE %s (pk int, ck int, category text, vendor text, price int, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(category) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(vendor) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(price) USING 'StorageAttachedIndex'");
        disableCompaction();
    }

    private void insert(List<TestRow> rows, int pk, int ck, String category, Integer price)
    {
        insert(rows, pk, ck, category, "v" + (pk % 2), price);
    }

    private void insert(List<TestRow> rows, int pk, int ck, String category, String vendor, Integer price)
    {
        execute("INSERT INTO %s (pk, ck, category, vendor, price) VALUES (?, ?, ?, ?, ?)", pk, ck, category, vendor, price);
        rows.removeIf(r -> r.pk == pk && r.ck == ck);
        rows.add(new TestRow(pk, ck, category, price));
    }

    /**
     * Computes the expected result of the aggregation query from the given logical data set: one row per
     * distinct non-null category, in category order, with count(*), count(price), min, max, sum and avg.
     */
    private static Object[][] expectedGroups(List<TestRow> rows, Predicate<TestRow> filter)
    {
        TreeMap<String, Aggregates> groups = new TreeMap<>();
        for (TestRow row : rows)
        {
            if (row.category == null || !filter.test(row))
                continue;
            groups.computeIfAbsent(row.category, k -> new Aggregates()).add(row.price);
        }

        Object[][] result = new Object[groups.size()][];
        int i = 0;
        for (Map.Entry<String, Aggregates> e : groups.entrySet())
        {
            Aggregates agg = e.getValue();
            result[i++] = row(e.getKey(), agg.countStar, agg.countPrice, agg.min, agg.max, agg.sum, agg.avg());
        }
        return result;
    }

    private void assertGroups(List<TestRow> rows)
    {
        assertRows(execute(AGGREGATION_QUERY + " GROUP BY category"), expectedGroups(rows, r -> true));
    }

    @Test
    public void testTextGroupedColumnThroughWriteLifecycle()
    {
        createTableAndIndexes();
        List<TestRow> rows = new ArrayList<>();

        // Memtable only
        insert(rows, 1, 1, "apple", 10);
        insert(rows, 1, 2, "banana", 20);
        insert(rows, 2, 1, "apple", 30);
        insert(rows, 3, 1, "cherry", 5);
        assertGroups(rows);

        // Flushed to a first sstable
        flush();
        assertGroups(rows);

        // Overlapping groups between the sstable and the memtable
        insert(rows, 4, 1, "banana", 40);
        insert(rows, 5, 1, "apple", null); // null price: counted by count(*) but not by count(price)/sum/avg
        insert(rows, 6, 1, "date", 7);
        assertGroups(rows);

        // Second sstable, overlapping groups across sstables
        flush();
        assertGroups(rows);

        // Third source: more overlapping data in the memtable
        insert(rows, 7, 1, "apple", 12);
        insert(rows, 8, 1, "cherry", 13);
        assertGroups(rows);

        // Compacted into a single sstable
        flush();
        compact();
        assertGroups(rows);
    }

    @Test
    public void testNumericGroupedColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, bucket int, price int)");
        createIndex("CREATE CUSTOM INDEX ON %s(bucket) USING 'StorageAttachedIndex'");
        disableCompaction();

        TreeMap<Integer, List<Integer>> expected = new TreeMap<>();
        int pk = 0;
        for (int i = 0; i < 50; i++)
        {
            int bucket = i % 7 - 3; // include negative buckets to exercise numeric encoding order
            int price = i * 3;
            execute("INSERT INTO %s (pk, bucket, price) VALUES (?, ?, ?)", pk++, bucket, price);
            expected.computeIfAbsent(bucket, k -> new ArrayList<>()).add(price);
            if (i == 20)
                flush();
        }

        beforeAndAfterFlush(() -> {
            Object[][] expectedRows = expected.entrySet().stream().map(e -> {
                List<Integer> prices = e.getValue();
                long count = prices.size();
                int min = prices.stream().mapToInt(Integer::intValue).min().orElseThrow();
                int max = prices.stream().mapToInt(Integer::intValue).max().orElseThrow();
                int sum = prices.stream().mapToInt(Integer::intValue).sum();
                return row(e.getKey(), count, min, max, sum, sum / (int) count);
            }).toArray(Object[][]::new);

            assertRows(execute("SELECT bucket, count(*), min(price), max(price), sum(price), avg(price) FROM %s GROUP BY bucket"),
                       expectedRows);
        });
    }

    @Test
    public void testUpdatesMovingRowsBetweenGroups()
    {
        createTableAndIndexes();
        List<TestRow> rows = new ArrayList<>();

        insert(rows, 1, 1, "apple", 10);
        insert(rows, 2, 1, "apple", 20);
        insert(rows, 3, 1, "banana", 30);
        flush();

        // Move a row from 'apple' to 'banana' with the update in the memtable while the stale value
        // is still present in the flushed sstable index.
        insert(rows, 1, 1, "banana", 10);
        assertGroups(rows);

        // Move it again, with both stale versions in sstables
        flush();
        insert(rows, 1, 1, "cherry", 15);
        assertGroups(rows);

        // Also change the aggregated value of another row without changing its group
        insert(rows, 2, 1, "apple", 25);
        assertGroups(rows);

        flush();
        assertGroups(rows);

        compact();
        assertGroups(rows);
    }

    @Test
    public void testDeletedRowsAndNullGroupedColumn()
    {
        createTableAndIndexes();
        List<TestRow> rows = new ArrayList<>();

        insert(rows, 1, 1, "apple", 10);
        insert(rows, 1, 2, "apple", 20);
        insert(rows, 2, 1, "banana", 30);
        insert(rows, 3, 1, "banana", 40);
        insert(rows, 4, 1, "cherry", 50);
        // Rows without a value for the grouped column are not part of any group (they are not in the index)
        insert(rows, 5, 1, null, 60);
        flush();

        // Row deletion in the memtable, shadowing an sstable row
        execute("DELETE FROM %s WHERE pk = 1 AND ck = 2");
        rows.removeIf(r -> r.pk == 1 && r.ck == 2);
        assertGroups(rows);

        // Partition deletion removing the only row of a group
        execute("DELETE FROM %s WHERE pk = 4");
        rows.removeIf(r -> r.pk == 4);
        assertGroups(rows);

        // Setting the grouped column to null removes the row from all groups
        execute("UPDATE %s SET category = null WHERE pk = 3 AND ck = 1");
        rows.removeIf(r -> r.pk == 3 && r.ck == 1);
        rows.add(new TestRow(3, 1, null, 40));
        assertGroups(rows);

        flush();
        assertGroups(rows);

        compact();
        assertGroups(rows);

        // Sanity check: the null-category rows are really absent from the grouped results
        UntypedResultSet result = execute("SELECT category FROM %s GROUP BY category");
        result.forEach(r -> assertThat(r.has("category")).isTrue());
    }

    @Test
    public void testWhereClauseCombinedWithGroupBy()
    {
        createTableAndIndexes();
        List<TestRow> rows = new ArrayList<>();

        for (int i = 0; i < 30; i++)
            insert(rows, i, 0, "cat" + (i % 4), "vendor" + (i % 3), i);
        flush();
        for (int i = 30; i < 60; i++)
            insert(rows, i, 0, "cat" + (i % 5), "vendor" + (i % 3), i);

        // SAI-filtered on another indexed column + grouped: only vendor0 rows (pk % 3 == 0)
        assertRows(execute(AGGREGATION_QUERY + " WHERE vendor = 'vendor0' GROUP BY category"),
                   expectedGroups(rows, r -> r.pk % 3 == 0));

        // Numeric range filter on an indexed column + grouped
        assertRows(execute(AGGREGATION_QUERY + " WHERE price >= 15 AND price < 45 GROUP BY category"),
                   expectedGroups(rows, r -> r.price != null && r.price >= 15 && r.price < 45));

        // Filter on the grouped column itself
        assertRows(execute(AGGREGATION_QUERY + " WHERE category = 'cat1' GROUP BY category"),
                   expectedGroups(rows, r -> "cat1".equals(r.category)));

        // Filter matching nothing
        assertRows(execute(AGGREGATION_QUERY + " WHERE vendor = 'nope' GROUP BY category"));
    }

    @Test
    public void testPartitionRestrictedGroupBy()
    {
        // Regression test (review round 2, M3): a partition-restricted GROUP BY takes the
        // SinglePartitionReadQuery.Group execution path, whose executeInternal used to skip
        // postReconciliationProcessing — folding rows in primary-key order instead of grouped-column order
        // and returning split groups with wrong counts. Rows interleave group values across clusterings so
        // clustering order and grouped-column order disagree.
        createTableAndIndexes();
        List<TestRow> rows = new ArrayList<>();

        insert(rows, 1, 1, "apple", 10);
        insert(rows, 1, 2, "banana", 20);
        insert(rows, 1, 3, "apple", 30);
        insert(rows, 1, 4, "cherry", 5);
        insert(rows, 1, 5, "banana", 7);
        insert(rows, 2, 1, "apple", 40);
        insert(rows, 2, 2, "date", 50);

        for (int i = 0; i < 3; i++)
        {
            // single-partition restriction
            assertRows(execute(AGGREGATION_QUERY + " WHERE pk = 1 GROUP BY category"),
                       expectedGroups(rows, r -> r.pk == 1));
            // a second partition, with groups overlapping partition 1's
            // (pk IN (...) combined with indexed-column queries is rejected at prepare time, so a
            // multi-command Group is not reachable for Mode R; single-partition Groups are.)
            assertRows(execute(AGGREGATION_QUERY + " WHERE pk = 2 GROUP BY category"),
                       expectedGroups(rows, r -> r.pk == 2));

            if (i == 0)
                flush();
            else if (i == 1)
                compact();
        }
    }

    @Test
    public void testLimitAppliesToGroups()
    {
        createTableAndIndexes();
        List<TestRow> rows = new ArrayList<>();

        insert(rows, 1, 1, "apple", 10);
        insert(rows, 2, 1, "banana", 20);
        insert(rows, 3, 1, "banana", 30);
        insert(rows, 4, 1, "cherry", 40);
        flush();
        insert(rows, 5, 1, "apple", 50);
        insert(rows, 6, 1, "date", 60);

        Object[][] allGroups = expectedGroups(rows, r -> true);
        assertThat(allGroups.length).isEqualTo(4);

        // LIMIT counts groups, not rows, and the aggregates of the returned groups are complete
        assertRows(execute(AGGREGATION_QUERY + " GROUP BY category LIMIT 2"), allGroups[0], allGroups[1]);
        assertRows(execute(AGGREGATION_QUERY + " GROUP BY category LIMIT 3"), allGroups[0], allGroups[1], allGroups[2]);
        assertRows(execute(AGGREGATION_QUERY + " GROUP BY category LIMIT 10"), allGroups);
    }

    @Test
    public void testSelectionShapes()
    {
        createTableAndIndexes();
        List<TestRow> rows = new ArrayList<>();
        insert(rows, 1, 1, "apple", 10);
        insert(rows, 2, 1, "apple", 20);
        insert(rows, 3, 1, "banana", 5);
        flush();
        insert(rows, 4, 1, "banana", 15);

        // Aggregates only (the grouped column is fetched internally but not returned)
        assertRows(execute("SELECT count(*) FROM %s GROUP BY category"), row(2L), row(2L));

        // Aggregate on the grouped column itself
        assertRows(execute("SELECT category, min(category), count(category) FROM %s GROUP BY category"),
                   row("apple", "apple", 2L), row("banana", "banana", 2L));

        // Non-aggregated extra column: returns the first value of each group (existing GROUP BY semantics)
        UntypedResultSet result = execute("SELECT category, pk, count(*) FROM %s GROUP BY category");
        assertThat(result.size()).isEqualTo(2);
    }

    @Test
    public void testValidationErrors()
    {
        createTable("CREATE TABLE %s (pk int, ck int, category text, vendor text, other text, analyzed text, " +
                    "tags list<text>, price int, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(category) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(vendor) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(analyzed) USING 'StorageAttachedIndex' " +
                    "WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(tags) USING 'StorageAttachedIndex'");

        // Multiple non-PK grouping columns
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s GROUP BY category, vendor"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining(SelectStatement.GROUP_BY_MULTIPLE_NON_PK_COLUMNS_ERROR);

        // Mixing PK and indexed non-PK grouping columns
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s GROUP BY pk, category"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining(SelectStatement.GROUP_BY_MULTIPLE_NON_PK_COLUMNS_ERROR);

        // Non-indexed non-PK column keeps the legacy error
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s GROUP BY other"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("Group by is currently only supported on the columns of the PRIMARY KEY");

        // Analyzed index cannot provide grouping
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s GROUP BY analyzed"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("its index does not support grouping");

        // Collection column cannot provide grouping
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s GROUP BY tags"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("its index does not support grouping");

        // Cannot be combined with ORDER BY
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s WHERE pk = 0 GROUP BY category ORDER BY ck"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining(SelectStatement.GROUP_BY_NON_PK_COLUMN_WITH_ORDER_BY_ERROR);

        // Cannot be combined with PER PARTITION LIMIT
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s GROUP BY category PER PARTITION LIMIT 1"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining(SelectStatement.GROUP_BY_NON_PK_COLUMN_WITH_PER_PARTITION_LIMIT_ERROR);

        // Cannot be combined with SELECT DISTINCT
        assertThatThrownBy(() -> execute("SELECT DISTINCT pk FROM %s GROUP BY category"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining(SelectStatement.GROUP_BY_NON_PK_COLUMN_WITH_DISTINCT_ERROR);
    }

    @Test
    public void testPkPrefixGroupByIsUnchanged()
    {
        // Regression check: GROUP BY on primary key columns must behave exactly as before, even when the
        // table has SAI indexes on regular columns.
        createTableAndIndexes();
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (1, 1, 'a', 10)");
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (1, 2, 'b', 20)");
        execute("INSERT INTO %s (pk, ck, category, price) VALUES (2, 1, 'a', 30)");
        flush();

        assertRows(execute("SELECT pk, count(*), sum(price) FROM %s GROUP BY pk"),
                   row(1, 2L, 30), row(2, 1L, 30));
        assertRows(execute("SELECT pk, ck, count(*) FROM %s GROUP BY pk, ck"),
                   row(1, 1, 1L), row(1, 2, 1L), row(2, 1, 1L));

        // GROUP BY on PK combined with aggregation and an ORDER BY on an indexed column is still rejected
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s WHERE pk = 1 GROUP BY pk ORDER BY category LIMIT 4"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessage(SelectStatement.TOPK_AGGREGATION_ERROR);
    }

    @Test
    public void testAggregationSpecificationSerializationRoundTrip() throws Exception
    {
        createTableAndIndexes();
        TableMetadata metadata = getCurrentColumnFamilyStore().metadata();
        ColumnMetadata column = metadata.getColumn(ColumnIdentifier.getInterned("category", false));
        AggregationSpecification spec =
            AggregationSpecification.aggregateByIndexedColumnFactory(column).newInstance(QueryOptions.DEFAULT);
        assertThat(spec.kind()).isEqualTo(AggregationSpecification.Kind.AGGREGATE_BY_INDEXED_COLUMN);

        // Serializing to a peer below VERSION_DS_20 must fail with a clear error (review round 2, M1)
        assertThatThrownBy(() -> AggregationSpecification.serializer.serializedSize(spec, MessagingService.VERSION_DS_12))
            .isInstanceOf(UnsupportedOperationException.class)
            .hasMessageContaining("fully upgraded");

        int version = MessagingService.current_version;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            AggregationSpecification.serializer.serialize(spec, out, version);
            assertThat(out.getLength()).isEqualTo(AggregationSpecification.serializer.serializedSize(spec, version));

            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
            {
                AggregationSpecification deserialized = AggregationSpecification.serializer.deserialize(in, version, metadata);
                assertThat(deserialized.kind()).isEqualTo(AggregationSpecification.Kind.AGGREGATE_BY_INDEXED_COLUMN);
                assertThat(deserialized.newGroupMaker()).isNotNull();
            }
        }
    }

    /** Runs the given block with the sai_group_by_rows guardrail set to the given thresholds, restoring defaults. */
    private static void withGroupByRowsThresholds(int warn, int fail, Runnable block)
    {
        int oldWarn = Guardrails.instance.getSaiGroupByRowsWarnThreshold();
        int oldFail = Guardrails.instance.getSaiGroupByRowsFailThreshold();
        Guardrails.instance.setSaiGroupByRowsThreshold(warn, fail);
        try
        {
            block.run();
        }
        finally
        {
            Guardrails.instance.setSaiGroupByRowsThreshold(oldWarn, oldFail);
        }
    }

    private List<TestRow> createTableAndInsertRows(int count)
    {
        createTableAndIndexes();
        List<TestRow> rows = new ArrayList<>();
        for (int i = 0; i < count; i++)
            insert(rows, i, 0, "cat" + (i % 3), i);
        flush();
        return rows;
    }

    @Test
    public void testGroupByRowsGuardrailFailThreshold()
    {
        List<TestRow> rows = createTableAndInsertRows(20);

        withGroupByRowsThresholds(5, 10, () -> {
            // The replica-side accumulation breaches the fail threshold (20 matching rows > 10) and aborts the
            // query with a SAI_GROUP_BY_ROWS_EXCEEDED failure, even though the LIMIT (counting groups) is 1
            assertThatThrownBy(() -> execute(AGGREGATION_QUERY + " GROUP BY category"))
                .hasMessageContaining(RequestFailureReason.SAI_GROUP_BY_ROWS_EXCEEDED.name());
            assertThatThrownBy(() -> execute(AGGREGATION_QUERY + " GROUP BY category LIMIT 1"))
                .hasMessageContaining(RequestFailureReason.SAI_GROUP_BY_ROWS_EXCEEDED.name());

            // A query matching fewer rows than the fail threshold still works (7 'cat0' rows, warns only)...
            assertRows(execute(AGGREGATION_QUERY + " WHERE category = 'cat0' GROUP BY category"),
                       expectedGroups(rows, r -> "cat0".equals(r.category)));

            // ... and so do non-GROUP-BY queries: the node survived the guardrail breach
            assertThat(execute("SELECT * FROM %s WHERE category = 'cat1'").size()).isEqualTo(7);
        });

        // With the default thresholds restored the failing query works again
        assertGroups(rows);
    }

    @Test
    public void testGroupByRowsGuardrailWarnThreshold()
    {
        List<TestRow> rows = createTableAndInsertRows(20);

        withGroupByRowsThresholds(5, 100, () -> {
            // Between warn (5) and fail (100): results are complete and a client warning is emitted by the
            // coordinator-side row collection (TopKProcessor#reorder)
            ClientWarn.instance.captureWarnings();
            assertRows(execute(AGGREGATION_QUERY + " GROUP BY category"), expectedGroups(rows, r -> true));
            List<String> warnings = ClientWarn.instance.getWarnings();
            ClientWarn.instance.resetWarnings();
            assertThat(warnings).isNotNull();
            assertThat(warnings.toString()).contains("sai_group_by_rows");
        });
    }

    @Test
    public void testGroupByRowsGuardrailUnderThresholdUnaffected()
    {
        List<TestRow> rows = createTableAndInsertRows(20);

        withGroupByRowsThresholds(50, 100, () -> {
            ClientWarn.instance.captureWarnings();
            assertRows(execute(AGGREGATION_QUERY + " GROUP BY category"), expectedGroups(rows, r -> true));
            List<String> warnings = ClientWarn.instance.getWarnings();
            ClientWarn.instance.resetWarnings();
            assertThat(warnings == null ? "" : warnings.toString()).doesNotContain("sai_group_by_rows");
        });
    }

    @Test
    public void testGroupByRowsGuardrailDoesNotApplyToBoundedTopK()
    {
        createTableAndInsertRows(20);

        withGroupByRowsThresholds(2, 5, () -> {
            // Bounded top-k (ORDER BY on the indexed column with a LIMIT) materializes more rows than both
            // thresholds but is exempt from the guardrail: it is already bounded by its LIMIT
            ClientWarn.instance.captureWarnings();
            assertThat(execute("SELECT pk FROM %s ORDER BY category LIMIT 15").size()).isEqualTo(15);
            List<String> warnings = ClientWarn.instance.getWarnings();
            ClientWarn.instance.resetWarnings();
            assertThat(warnings == null ? "" : warnings.toString()).doesNotContain("sai_group_by_rows");
        });
    }

    @Test
    public void testBoundedGroupByLimitsRejectedForIndexedColumnSpec()
    {
        // The IndexedColumnGroupMaker cannot detect group boundaries without row content (its row-less isNewGroup
        // overload, called per row by the DataLimits counters on the live path, conservatively reports every row
        // as a new group), so pairing this aggregation kind with bounded group-by limits would silently truncate
        // groups after N rows. Such limits must fail fast at construction.
        createTableAndIndexes();
        TableMetadata metadata = getCurrentColumnFamilyStore().metadata();
        ColumnMetadata column = metadata.getColumn(ColumnIdentifier.getInterned("category", false));
        AggregationSpecification spec =
            AggregationSpecification.aggregateByIndexedColumnFactory(column).newInstance(QueryOptions.DEFAULT);

        int noLimit = DataLimits.NO_LIMIT;
        assertThatThrownBy(() -> DataLimits.groupByLimits(10, noLimit, noLimit, noLimit, spec))
            .isInstanceOf(UnsupportedOperationException.class)
            .hasMessageContaining("unbounded");
        assertThatThrownBy(() -> DataLimits.groupByLimits(noLimit, 10, noLimit, noLimit, spec))
            .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> DataLimits.groupByLimits(noLimit, noLimit, 1024, noLimit, spec))
            .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> DataLimits.groupByLimits(noLimit, noLimit, noLimit, 10, spec))
            .isInstanceOf(UnsupportedOperationException.class);

        // The all-unbounded limits used by Mode R queries are accepted, but bounding them afterwards (e.g. paging,
        // which Mode R queries bypass) also fails fast
        DataLimits unbounded = DataLimits.groupByLimits(noLimit, noLimit, noLimit, noLimit, spec);
        assertThatThrownBy(() -> unbounded.forPaging(PageSize.inRows(100)))
            .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    public void testLargeNumberOfGroupsAndRows()
    {
        // Exercises the streaming path with more rows than the internal bulk-fetch batches
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, category text, price int)");
        createIndex("CREATE CUSTOM INDEX ON %s(category) USING 'StorageAttachedIndex'");
        disableCompaction();

        TreeMap<String, long[]> expected = new TreeMap<>(); // category -> [count, sum]
        for (int i = 0; i < 2000; i++)
        {
            String category = String.format("cat%03d", i % 100);
            execute("INSERT INTO %s (pk, category, price) VALUES (?, ?, ?)", i, category, i);
            long[] agg = expected.computeIfAbsent(category, k -> new long[2]);
            agg[0]++;
            agg[1] += i;
            if (i % 500 == 499)
                flush();
        }

        Object[][] expectedRows = expected.entrySet().stream()
                                          .map(e -> row(e.getKey(), e.getValue()[0], (int) e.getValue()[1]))
                                          .toArray(Object[][]::new);
        assertRows(execute("SELECT category, count(*), sum(price) FROM %s GROUP BY category"), expectedRows);
    }
}
