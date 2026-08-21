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

package org.apache.cassandra.index.sai.cql;

import java.util.Collections;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.Random;
import java.util.TreeMap;

import org.junit.Test;

import org.apache.cassandra.cql3.CQLStatement;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.aggregation.GroupScanExecutor;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the exact staleness mode of partial-aggregate pushdown ("Mode P"):
 * {@code SELECT ... GROUP BY <indexed col> WITH aggregation_options = {'mode':'index', 'staleness':'exact'}}.
 * <p>
 * Unlike {@code assume_immutable} (see {@link AggregationPushdownTest}), exact mode must return results identical
 * to mode {@code 'rows'} and to the client-side ground truth under ANY workload: updates that move rows between
 * groups, row deletions, partition deletions, expired data, and any mix of memtables and sstables. The
 * {@code StalenessDetector} proves clean views (single append-only sources, disjoint key ranges) and keeps them on
 * the pure-index-math path (asserted via {@link GroupScanExecutor#exactCleanScans()}), while dirty views divert
 * possibly-stale postings into targeted reconciled row reads (asserted via
 * {@link GroupScanExecutor#conflictRowsResolved()}).
 */
public class AggregationPushdownExactTest extends SAITester
{
    private static final String SELECTION = "SELECT category, count(*) FROM %s";
    private static final String MODE_EXACT =
        " WITH aggregation_options = {'mode':'index', 'staleness':'exact'}";
    private static final String MODE_EXACT_DEFAULT = // 'exact' is the default staleness
        " WITH aggregation_options = {'mode':'index'}";
    private static final String MODE_ROWS =
        " WITH aggregation_options = {'mode':'rows'}";
    private static final String EXACT_QUERY = SELECTION + " GROUP BY category" + MODE_EXACT;
    private static final String EXACT_DEFAULT_QUERY = SELECTION + " GROUP BY category" + MODE_EXACT_DEFAULT;
    private static final String ROWS_QUERY = SELECTION + " GROUP BY category" + MODE_ROWS;

    private void createTableAndIndex()
    {
        createTable("CREATE TABLE %s (pk int, ck int, category text, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(category) USING 'StorageAttachedIndex'");
        disableCompaction();
    }

    /**
     * Ground truth from a plain (index-less) full scan: one (category, count) row per distinct non-null category,
     * in category order.
     */
    private Object[][] groundTruth()
    {
        TreeMap<String, Long> groups = new TreeMap<>();
        for (UntypedResultSet.Row row : execute("SELECT category FROM %s"))
        {
            if (row.has("category"))
                groups.merge(row.getString("category"), 1L, Long::sum);
        }
        Object[][] result = new Object[groups.size()][];
        int i = 0;
        for (Map.Entry<String, Long> e : groups.entrySet())
            result[i++] = row(e.getKey(), e.getValue());
        return result;
    }

    /** Asserts that exact pushdown, mode 'rows' and the ground truth full scan all agree. */
    private void assertExactAgreesWithGroundTruth()
    {
        Object[][] expected = groundTruth();
        assertRows(execute(EXACT_QUERY), expected);
        assertRows(execute(ROWS_QUERY), expected);
    }

    /**
     * THE core test: randomized interleavings of inserts, overwrites that move rows between groups, row deletes,
     * partition deletes, cell tombstones (category = null), flushes and compactions, continuously comparing
     * {@code staleness:'exact'} against mode {@code 'rows'} and the client-side ground truth.
     */
    @Test
    public void testFuzzInterleavedMutations()
    {
        long[] seeds = { 1L, 42L, 20260702L, 987654321L };
        for (long seed : seeds)
        {
            createTableAndIndex();
            Random random = new Random(seed);
            int verified = 0;
            for (int op = 0; op < 140; op++)
            {
                int pk = random.nextInt(24);
                int ck = random.nextInt(3);
                int kind = random.nextInt(100);
                if (kind < 55)
                {
                    // insert or overwrite (rows freely move between groups)
                    execute("INSERT INTO %s (pk, ck, category) VALUES (?, ?, ?)", pk, ck, "cat" + random.nextInt(6));
                }
                else if (kind < 67)
                {
                    execute("DELETE FROM %s WHERE pk = ? AND ck = ?", pk, ck);
                }
                else if (kind < 73)
                {
                    execute("DELETE FROM %s WHERE pk = ?", pk);
                }
                else if (kind < 78)
                {
                    // cell tombstone: the row (if any) leaves its group but stays alive
                    execute("UPDATE %s SET category = null WHERE pk = ? AND ck = ?", pk, ck);
                }
                else if (kind < 88)
                {
                    flush();
                }
                else if (kind < 92)
                {
                    compact();
                }
                else
                {
                    // no-op slot reserved for keeping ratios stable across seeds
                }

                if (op % 12 == 11)
                {
                    assertExactAgreesWithGroundTruth();
                    verified++;
                }
            }
            assertExactAgreesWithGroundTruth();
            assertThat(verified).isGreaterThan(5);
        }
    }

    /**
     * The metric-column analog of {@link #testFuzzInterleavedMutations}: randomized interleavings of inserts,
     * metric-only overwrites (a row's price changes between sstables while its category posting stays in an older
     * segment: THE critical stale-COLUMN_VALUES case), group moves, metric nulls, deletes, flushes and compactions,
     * continuously comparing the pushdown metric aggregates ({@code sum}/{@code avg}/{@code min}/{@code max}/
     * {@code count}) against mode {@code 'rows'} (the native CQL aggregates over the real rows).
     */
    @Test
    public void testFuzzMetricOverwrites()
    {
        org.apache.cassandra.index.sai.SAIUtil.setCurrentVersion(org.apache.cassandra.index.sai.disk.format.Version.AGGREGATION_EARLIEST);
        try
        {
            String selection = "SELECT category, count(*), count(price), sum(price), avg(price), min(price), max(price) FROM %s";
            long[] seeds = { 7L, 4242L, 20260703L };
            for (long seed : seeds)
            {
                createTable("CREATE TABLE %s (pk int, ck int, category text, price int, PRIMARY KEY (pk, ck))");
                createIndex("CREATE CUSTOM INDEX ON %s(category) USING 'StorageAttachedIndex'");
                createIndex("CREATE CUSTOM INDEX ON %s(price) USING 'StorageAttachedIndex'");
                disableCompaction();

                Random random = new Random(seed);
                int verified = 0;
                for (int op = 0; op < 140; op++)
                {
                    int pk = random.nextInt(24);
                    int ck = random.nextInt(3);
                    int kind = random.nextInt(100);
                    if (kind < 35)
                    {
                        // insert or full overwrite (row may move between groups, price changes)
                        execute("INSERT INTO %s (pk, ck, category, price) VALUES (?, ?, ?, ?)",
                                pk, ck, "cat" + random.nextInt(5), random.nextInt(2001) - 1000);
                    }
                    else if (kind < 55)
                    {
                        // metric-only overwrite: the category posting (if any) stays in its original source while
                        // a newer source carries the new price - stale COLUMN_VALUES entries must not be used
                        execute("UPDATE %s SET price = ? WHERE pk = ? AND ck = ?",
                                random.nextInt(2001) - 1000, pk, ck);
                    }
                    else if (kind < 62)
                    {
                        // metric null-out: the row stays in its group but must leave sum/avg/min/max/count(price)
                        execute("UPDATE %s SET price = null WHERE pk = ? AND ck = ?", pk, ck);
                    }
                    else if (kind < 70)
                    {
                        execute("DELETE FROM %s WHERE pk = ? AND ck = ?", pk, ck);
                    }
                    else if (kind < 75)
                    {
                        execute("DELETE FROM %s WHERE pk = ?", pk);
                    }
                    else if (kind < 88)
                    {
                        flush();
                    }
                    else if (kind < 92)
                    {
                        compact();
                    }

                    if (op % 12 == 11)
                    {
                        assertMetricAgreement(selection);
                        verified++;
                    }
                }
                assertMetricAgreement(selection);
                assertThat(verified).isGreaterThan(5);
            }
        }
        finally
        {
            org.apache.cassandra.index.sai.SAIUtil.resetCurrentVersion();
        }
    }

    /** Asserts pushdown metric aggregates byte-for-byte equal to the native mode 'rows' fold. */
    private void assertMetricAgreement(String selection)
    {
        UntypedResultSet pushdown = execute(selection + " GROUP BY category" + MODE_EXACT);
        UntypedResultSet reference = execute(selection + " GROUP BY category" + MODE_ROWS);
        assertThat(materialize(pushdown)).isEqualTo(materialize(reference));
    }

    private static java.util.List<java.util.List<java.nio.ByteBuffer>> materialize(UntypedResultSet resultSet)
    {
        java.util.List<java.util.List<java.nio.ByteBuffer>> rows = new java.util.ArrayList<>();
        int columns = resultSet.metadata().size();
        for (UntypedResultSet.Row row : resultSet)
        {
            java.util.List<java.nio.ByteBuffer> values = new java.util.ArrayList<>(columns);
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
    public void testProveCleanFastPathAppendOnly()
    {
        createTableAndIndex();
        for (int i = 0; i < 20; i++)
            execute("INSERT INTO %s (pk, ck, category) VALUES (?, ?, ?)", i, 0, "cat" + (i % 4));

        // Append-only, memtable-only: a single clean source, no conflict resolution
        long cleanBefore = GroupScanExecutor.exactCleanScans();
        long conflictScansBefore = GroupScanExecutor.exactConflictScans();
        long conflictRowsBefore = GroupScanExecutor.conflictRowsResolved();
        assertExactAgreesWithGroundTruth();
        assertRows(execute(EXACT_DEFAULT_QUERY), groundTruth());
        assertThat(GroupScanExecutor.exactCleanScans()).isGreaterThan(cleanBefore);
        assertThat(GroupScanExecutor.exactConflictScans()).isEqualTo(conflictScansBefore);
        assertThat(GroupScanExecutor.conflictRowsResolved()).isEqualTo(conflictRowsBefore);

        // Append-only, single flushed sstable: still provably clean
        flush();
        cleanBefore = GroupScanExecutor.exactCleanScans();
        conflictScansBefore = GroupScanExecutor.exactConflictScans();
        conflictRowsBefore = GroupScanExecutor.conflictRowsResolved();
        assertExactAgreesWithGroundTruth();
        assertThat(GroupScanExecutor.exactCleanScans()).isGreaterThan(cleanBefore);
        assertThat(GroupScanExecutor.exactConflictScans()).isEqualTo(conflictScansBefore);
        assertThat(GroupScanExecutor.conflictRowsResolved()).isEqualTo(conflictRowsBefore);
    }

    @Test
    public void testExactWithHeavyOverwrites()
    {
        createTableAndIndex();
        for (int i = 0; i < 30; i++)
            execute("INSERT INTO %s (pk, ck, category) VALUES (?, ?, ?)", i, 0, "cat" + (i % 3));
        flush();

        // Move half of the rows to different groups, spread over another sstable and the memtable
        for (int i = 0; i < 15; i++)
            execute("INSERT INTO %s (pk, ck, category) VALUES (?, ?, ?)", i, 0, "cat" + ((i % 3) + 3));
        flush();
        for (int i = 15; i < 22; i++)
            execute("INSERT INTO %s (pk, ck, category) VALUES (?, ?, ?)", i, 0, "moved");

        long conflictScansBefore = GroupScanExecutor.exactConflictScans();
        long conflictRowsBefore = GroupScanExecutor.conflictRowsResolved();
        assertExactAgreesWithGroundTruth();
        assertThat(GroupScanExecutor.exactConflictScans()).isGreaterThan(conflictScansBefore);
        assertThat(GroupScanExecutor.conflictRowsResolved()).isGreaterThan(conflictRowsBefore);

        // ... and compaction reconciles everything back into a provably clean single source
        flush();
        compact();
        long cleanBefore = GroupScanExecutor.exactCleanScans();
        assertExactAgreesWithGroundTruth();
        assertThat(GroupScanExecutor.exactCleanScans()).isGreaterThan(cleanBefore);
    }

    @Test
    public void testMemtableResidentUpdatesAndDeletes()
    {
        createTableAndIndex();
        for (int i = 0; i < 12; i++)
            execute("INSERT INTO %s (pk, ck, category) VALUES (?, ?, ?)", i, 0, "cat" + (i % 3));
        flush();

        // All of the following mutations stay in the memtable: updates moving rows between groups, row deletes,
        // partition deletes and cell tombstones. assume_immutable cannot even see some of these (partition
        // deletions never reach the memtable index); exact mode must stay correct.
        execute("INSERT INTO %s (pk, ck, category) VALUES (?, ?, ?)", 0, 0, "moved");
        execute("UPDATE %s SET category = ? WHERE pk = ? AND ck = ?", "moved", 1, 0);
        execute("DELETE FROM %s WHERE pk = ? AND ck = ?", 2, 0);
        execute("DELETE FROM %s WHERE pk = ?", 3);
        execute("UPDATE %s SET category = null WHERE pk = ? AND ck = ?", 4, 0);
        // ... plus a fresh memtable-only row and a memtable-only row that is deleted again
        execute("INSERT INTO %s (pk, ck, category) VALUES (?, ?, ?)", 100, 0, "fresh");
        execute("INSERT INTO %s (pk, ck, category) VALUES (?, ?, ?)", 101, 0, "fresh");
        execute("DELETE FROM %s WHERE pk = ? AND ck = ?", 101, 0);

        long conflictRowsBefore = GroupScanExecutor.conflictRowsResolved();
        assertExactAgreesWithGroundTruth();
        assertThat(GroupScanExecutor.conflictRowsResolved()).isGreaterThan(conflictRowsBefore);

        // The same result once everything including the tombstones is flushed
        flush();
        assertExactAgreesWithGroundTruth();
    }

    @Test
    public void testPartitionDeleteOnlyInMemtable()
    {
        createTableAndIndex();
        execute("INSERT INTO %s (pk, ck, category) VALUES (1, 1, 'apple')");
        execute("INSERT INTO %s (pk, ck, category) VALUES (1, 2, 'apple')");
        execute("INSERT INTO %s (pk, ck, category) VALUES (2, 1, 'banana')");
        flush();

        // The partition deletion never reaches the memtable index (there is nothing to remove from it), so its
        // detection relies entirely on the memtable deletion-time statistics
        execute("DELETE FROM %s WHERE pk = 1");
        assertRows(execute(EXACT_QUERY), row("banana", 1L));
        assertRows(execute(ROWS_QUERY), row("banana", 1L));
    }

    @Test
    public void testTokenRangeRestrictionExact()
    {
        createTableAndIndex();
        for (int i = 0; i < 40; i++)
            execute("INSERT INTO %s (pk, ck, category) VALUES (?, ?, ?)", i, 0, "cat" + (i % 4));
        flush();
        // Overwrites and deletes over the flushed data, partially in the memtable
        for (int i = 0; i < 20; i += 2)
            execute("INSERT INTO %s (pk, ck, category) VALUES (?, ?, ?)", i, 0, "cat" + (i % 5));
        for (int i = 20; i < 30; i += 3)
            execute("DELETE FROM %s WHERE pk = ?", i);

        TreeMap<String, Long> expected = new TreeMap<>();
        for (UntypedResultSet.Row row : execute("SELECT category FROM %s WHERE token(pk) > token(17)"))
        {
            if (row.has("category"))
                expected.merge(row.getString("category"), 1L, Long::sum);
        }
        Object[][] expectedRows = expected.entrySet()
                                          .stream()
                                          .map(e -> row(e.getKey(), e.getValue()))
                                          .toArray(Object[][]::new);

        assertRows(execute(SELECTION + " WHERE token(pk) > token(17) GROUP BY category" + MODE_EXACT), expectedRows);
        assertRows(execute(SELECTION + " WHERE token(pk) > token(17) GROUP BY category" + MODE_ROWS), expectedRows);
    }

    @Test
    public void testMaxConflictRowsExceeded()
    {
        createTableAndIndex();
        for (int i = 0; i < 10; i++)
            execute("INSERT INTO %s (pk, ck, category) VALUES (?, ?, ?)", i, 0, "cat" + (i % 2));
        flush();
        // Overwrite everything: every posting of both sources is possibly stale
        for (int i = 0; i < 10; i++)
            execute("INSERT INTO %s (pk, ck, category) VALUES (?, ?, ?)", i, 0, "cat" + (i % 3));

        // Not enough allowed conflict rows: clear failure pointing at mode 'rows'
        assertThatThrownBy(() -> execute(SELECTION + " GROUP BY category" +
                                         " WITH aggregation_options = {'mode':'index', 'staleness':'exact', 'max_conflict_rows':'3'}"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("max_conflict_rows = 3")
            .hasMessageContaining("mode 'rows'");

        // Enough allowed conflict rows: exact results
        Object[][] expected = groundTruth();
        assertRows(execute(SELECTION + " GROUP BY category" +
                           " WITH aggregation_options = {'mode':'index', 'staleness':'exact', 'max_conflict_rows':'1000'}"),
                   expected);
    }

    @Test
    public void testDistributedReadPathExact()
    {
        createTableAndIndex();
        for (int i = 0; i < 10; i++)
            execute("INSERT INTO %s (pk, ck, category) VALUES (?, ?, ?)", i, 0, "cat" + (i % 3));
        flush();
        // Overwrites and deletes so the replica-side exact scan actually verifies rows
        execute("INSERT INTO %s (pk, ck, category) VALUES (0, 0, 'moved')");
        execute("DELETE FROM %s WHERE pk = 1");

        // The distributed (StorageProxy) path serializes the exact-staleness pushdown specification to the replica
        // scan and reduces the partials at the coordinator
        ClientState state = ClientState.forInternalCalls();
        QueryState queryState = new QueryState(state);
        CQLStatement statement = QueryProcessor.parseStatement(formatQuery(EXACT_QUERY), queryState.getClientState());
        statement.validate(queryState.getClientState());
        QueryOptions options = QueryOptions.forInternalCalls(Collections.emptyList());
        options.updateConsistency(ConsistencyLevel.ONE);
        ResultMessage.Rows rows = (ResultMessage.Rows) statement.execute(queryState, options, Dispatcher.RequestTime.forImmediateExecution());
        assertRows(UntypedResultSet.create(rows.result), groundTruth());
    }

    /**
     * The empty-memtable exclusion race: an empty memtable index registered in the query view is excluded from the
     * staleness analysis, and the view can be provably clean without it. A write landing between the analysis and
     * the scan must not make the scan iterate the (now non-empty) memtable without conflict checks: the row's old
     * value in the sstable is counted by the fast path, so counting the memtable copy too would double-count the
     * row. The scan must reuse the emptiness captured by the analysis (the racing write is then read as serialized
     * after the scan, which is exact).
     */
    @Test
    public void testRacingWriteIntoEmptyMemtableDoesNotDoubleCount()
    {
        createTableAndIndex();
        execute("INSERT INTO %s (pk, ck, category) VALUES (1, 0, 'a')");
        flush();

        // Deterministically set up the race window: register the empty memtable index in the view (the write path
        // does this for partition/range deletions without adding index content), ...
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        IndexContext context = getIndexContexts(KEYSPACE, currentTable()).iterator().next();
        context.initializeMemtableIndex(cfs.getTracker().getView().getCurrentMemtable());

        long cleanBefore = GroupScanExecutor.exactCleanScans();
        long rerunsBefore = GroupScanExecutor.exactValidationReruns();
        // ... then move the flushed row to another group from within the scan, between the staleness analysis and
        // the iterator construction
        GroupScanExecutor.setAfterStalenessAnalysisHook(
            () -> execute("INSERT INTO %s (pk, ck, category) VALUES (1, 0, 'b')"));
        try
        {
            // The row must be counted exactly once (under its pre-race group: the racing write is read as
            // serialized after the scan), never under both 'a' and 'b'
            assertRows(execute(EXACT_QUERY), row("a", 1L));
        }
        finally
        {
            GroupScanExecutor.setAfterStalenessAnalysisHook(null);
        }
        // The provably-clean fast path was used and skipping the captured-empty memtable needed no rerun
        assertThat(GroupScanExecutor.exactCleanScans()).isGreaterThan(cleanBefore);
        assertThat(GroupScanExecutor.exactValidationReruns()).isEqualTo(rerunsBefore);

        // Once the write is quiesced it must be visible
        assertRows(execute(EXACT_QUERY), row("b", 1L));
        assertExactAgreesWithGroundTruth();
    }

    /**
     * The seqlock-style post-validation: a write racing the scan into a memtable that IS scanned (captured
     * non-empty) surfaces in the live memtable trie iterator even though the captured key ranges/counters never
     * accounted for it. Here the racing update's old value sits in an sstable counted by the fast path (the view
     * is provably clean at analysis time: disjoint singleton key ranges), so without the post-scan fingerprint
     * check the row is counted under both its old and its new group. The validation must detect the change and
     * rerun with every posting diverted through reconciled row reads.
     */
    @Test
    public void testValidationRerunOnRacingMemtableWrite()
    {
        createTableAndIndex();
        execute("INSERT INTO %s (pk, ck, category) VALUES (1, 0, 'a')");
        flush();
        // Non-empty memtable whose captured key range (only pk 2) is disjoint from the sstable's (only pk 1)
        execute("INSERT INTO %s (pk, ck, category) VALUES (2, 0, 'm')");

        long cleanBefore = GroupScanExecutor.exactCleanScans();
        long rerunsBefore = GroupScanExecutor.exactValidationReruns();
        GroupScanExecutor.setAfterStalenessAnalysisHook(
            () -> execute("INSERT INTO %s (pk, ck, category) VALUES (1, 0, 'b')"));
        try
        {
            // Without the rerun this returns {a:1, b:1, m:1}: pk 1 double-counted (sstable fast path under 'a',
            // live memtable iterator under 'b')
            assertRows(execute(EXACT_QUERY), row("b", 1L), row("m", 1L));
        }
        finally
        {
            GroupScanExecutor.setAfterStalenessAnalysisHook(null);
        }
        assertThat(GroupScanExecutor.exactCleanScans()).isGreaterThan(cleanBefore);
        assertThat(GroupScanExecutor.exactValidationReruns()).isGreaterThan(rerunsBefore);

        assertExactAgreesWithGroundTruth();
    }

    /**
     * Regression test (review round 2, m32): a single racing write used to trigger an immediate divert-all
     * rerun, which offered every posting of every source to the conflict sink — overflowing
     * {@code max_conflict_rows} on any table larger than the bound, i.e. one racing write made exact mode
     * fail on large tables. The validation retry now re-analyzes freshly (seeing the racing write) and
     * diverts only the genuinely conflicted postings, so the query succeeds exactly.
     */
    @Test
    public void testValidationRetryDoesNotDivertEverything()
    {
        createTableAndIndex();
        int rows = 400;
        for (int i = 0; i < rows; i++)
            execute("INSERT INTO %s (pk, ck, category) VALUES (?, ?, ?)", i, 0, "cat" + (i % 3));
        flush();
        // live memtable row, disjoint key from the sstable rows
        execute("INSERT INTO %s (pk, ck, category) VALUES (1000, 0, 'cat0')");

        long rerunsBefore = GroupScanExecutor.exactValidationReruns();
        // the racing write lands after the first analysis captured its fingerprints
        GroupScanExecutor.setAfterStalenessAnalysisHook(
            () -> execute("INSERT INTO %s (pk, ck, category) VALUES (0, 0, 'moved')"));
        try
        {
            assertRows(execute(SELECTION + " GROUP BY category" +
                               " WITH aggregation_options = {'mode':'index', 'staleness':'exact', 'max_conflict_rows':'50'}"),
                       groundTruth());
        }
        finally
        {
            GroupScanExecutor.setAfterStalenessAnalysisHook(null);
        }
        assertThat(GroupScanExecutor.exactValidationReruns()).isGreaterThan(rerunsBefore);
        assertExactAgreesWithGroundTruth();
    }

    /**
     * Exercises the divert-all fallback branch of the validation retry loop (review round 2, m32 review
     * note): with a write racing EVERY pass's analysis, all {@code MAX_EXACT_SCAN_PASSES} validated passes
     * fail validation and the scan falls back to the guaranteed-exact divert-all pass, which needs no
     * validation — the result must still match the ground truth of every write injected so far.
     */
    @Test
    public void testSustainedRacingFallsBackToDivertAll()
    {
        createTableAndIndex();
        for (int i = 0; i < 20; i++)
            execute("INSERT INTO %s (pk, ck, category) VALUES (?, ?, ?)", i, 0, "cat" + (i % 3));
        flush();
        execute("INSERT INTO %s (pk, ck, category) VALUES (100, 0, 'live')");

        long rerunsBefore = GroupScanExecutor.exactValidationReruns();
        AtomicInteger injected = new AtomicInteger();
        Runnable inject = () -> execute("INSERT INTO %s (pk, ck, category) VALUES (?, 0, 'racer')",
                                        200 + injected.getAndIncrement());
        GroupScanExecutor.setAfterStalenessAnalysisHook(inject);   // races pass 1
        GroupScanExecutor.setAfterRetryAnalysisHook(inject);       // races every retry pass
        try
        {
            assertRows(execute(EXACT_QUERY), groundTruth());
        }
        finally
        {
            GroupScanExecutor.setAfterStalenessAnalysisHook(null);
            GroupScanExecutor.setAfterRetryAnalysisHook(null);
        }
        // every validated pass failed validation before the divert-all fallback produced the result
        assertThat(GroupScanExecutor.exactValidationReruns() - rerunsBefore)
            .isEqualTo(GroupScanExecutor.MAX_EXACT_SCAN_PASSES);
        assertThat(injected.get()).isEqualTo(GroupScanExecutor.MAX_EXACT_SCAN_PASSES);
        assertExactAgreesWithGroundTruth();
    }

    /**
     * {@code SkipListMemtable} (and {@code ShardedSkipListMemtable}) fold the per-update
     * {@code EncodingStats.minLocalDeletionTime} into {@code getMinLocalDeletionTime()} epoch-aware: an update
     * without any deletion carries the "no deletion" 2015 serialization epoch rather than {@code Long.MAX_VALUE}
     * and must not lower the minimum, or those memtables read as tombstone-bearing after their first insert and
     * permanently defeat the prove-clean fast path (while a genuine deletion must still lower it — see
     * {@link #testSkipListMemtablePartitionDeletionDetected}).
     */
    @Test
    public void testSkipListMemtableAppendOnlyProveClean()
    {
        createTable("CREATE TABLE %s (pk int, ck int, category text, PRIMARY KEY (pk, ck))" +
                    " WITH memtable = 'skiplist'");
        createIndex("CREATE CUSTOM INDEX ON %s(category) USING 'StorageAttachedIndex'");
        disableCompaction();
        for (int i = 0; i < 10; i++)
            execute("INSERT INTO %s (pk, ck, category) VALUES (?, ?, ?)", i, 0, "cat" + (i % 2));

        // Append-only skiplist memtable: a single clean source, pure index math
        long cleanBefore = GroupScanExecutor.exactCleanScans();
        long conflictScansBefore = GroupScanExecutor.exactConflictScans();
        assertExactAgreesWithGroundTruth();
        assertThat(GroupScanExecutor.exactCleanScans()).isGreaterThan(cleanBefore);
        assertThat(GroupScanExecutor.exactConflictScans()).isEqualTo(conflictScansBefore);

        // ... while a real deletion must still flip the signal and divert to row verification
        execute("DELETE FROM %s WHERE pk = 0 AND ck = 0");
        conflictScansBefore = GroupScanExecutor.exactConflictScans();
        assertExactAgreesWithGroundTruth();
        assertThat(GroupScanExecutor.exactConflictScans()).isGreaterThan(conflictScansBefore);
    }

    /**
     * A partition deletion is invisible to the memtable <em>index</em> (the write-path indexer only initializes
     * the index for it, so neither {@code updateCount()} nor {@code removalCount()} moves): the only signal that
     * can divert the shadowed postings is the memtable minimum local deletion time. The skiplist memtables fold
     * per-update {@code EncodingStats} minima; a raw fold would let the first deletion-free insert pin the min at
     * the "no deletion" 2015 epoch so that the later deletion's actual local deletion time never lowers it, and
     * exact mode would count the deleted row. Covers both skiplist implementations where the storage compatibility
     * mode allows declaring them in schema (sharded memtables are CC5-only; the shard fold itself is unit-tested
     * for every mode by {@code MemtableMinLocalDeletionTimeTest}).
     */
    @Test
    public void testSkipListMemtablePartitionDeletionDetected()
    {
        StorageCompatibilityMode compatibilityMode = DatabaseDescriptor.getStorageCompatibilityMode();
        boolean skipSharded = compatibilityMode != null && compatibilityMode.isBefore(CassandraVersion.CASSANDRA_5_0.major);
        String[] memtables = skipSharded ? new String[]{ "skiplist" } : new String[]{ "skiplist", "skiplist_sharded" };
        for (String memtable : memtables)
        {
            createTable("CREATE TABLE %s (pk int, ck int, category text, PRIMARY KEY (pk, ck))" +
                        " WITH memtable = '" + memtable + "'");
            createIndex("CREATE CUSTOM INDEX ON %s(category) USING 'StorageAttachedIndex'");
            disableCompaction();
            // The deletion-free inserts must NOT pin the memtable min local deletion time at the epoch...
            execute("INSERT INTO %s (pk, ck, category) VALUES (1, 0, 'a')");
            execute("INSERT INTO %s (pk, ck, category) VALUES (2, 0, 'b')");
            // ... so that this partition deletion (no clustering: never reaches the memtable index counters)
            // lowers it and trips the tombstone signal
            execute("DELETE FROM %s WHERE pk = 1");

            long conflictScansBefore = GroupScanExecutor.exactConflictScans();
            assertRows(execute(EXACT_QUERY), row("b", 1L));
            assertThat(GroupScanExecutor.exactConflictScans()).isGreaterThan(conflictScansBefore);
            assertExactAgreesWithGroundTruth();
        }
    }

    /**
     * Same as {@link #testSkipListMemtablePartitionDeletionDetected} for {@code trie_stage1} (regression test,
     * review round 2 M7): {@code TrieMemtableStage1} used to inherit the never-written
     * {@code AbstractMemtable.minLocalDeletionTime} default, so partition deletions, range tombstones and TTLs
     * resident only in that memtable were invisible to the tombstone signal and exact mode over-counted.
     */
    @Test
    public void testTrieStage1MemtableTombstonesDetected()
    {
        createTable("CREATE TABLE %s (pk int, ck int, category text, PRIMARY KEY (pk, ck))" +
                    " WITH memtable = 'trie_stage1'");
        createIndex("CREATE CUSTOM INDEX ON %s(category) USING 'StorageAttachedIndex'");
        disableCompaction();
        execute("INSERT INTO %s (pk, ck, category) VALUES (1, 0, 'a')");
        execute("INSERT INTO %s (pk, ck, category) VALUES (1, 1, 'a')");
        execute("INSERT INTO %s (pk, ck, category) VALUES (2, 0, 'b')");
        execute("INSERT INTO %s (pk, ck, category) VALUES (3, 0, 'c')");
        // partition deletion: never reaches the memtable index counters
        execute("DELETE FROM %s WHERE pk = 1");
        // range tombstone: same
        execute("DELETE FROM %s WHERE pk = 3 AND ck >= 0");

        long conflictScansBefore = GroupScanExecutor.exactConflictScans();
        assertRows(execute(EXACT_QUERY), row("b", 1L));
        assertThat(GroupScanExecutor.exactConflictScans()).isGreaterThan(conflictScansBefore);
        assertExactAgreesWithGroundTruth();
    }

    /** Same as {@link #testSkipListMemtablePartitionDeletionDetected} for a range tombstone. */
    @Test
    public void testSkipListMemtableRangeTombstoneDetected()
    {
        createTable("CREATE TABLE %s (pk int, ck int, category text, PRIMARY KEY (pk, ck))" +
                    " WITH memtable = 'skiplist'");
        createIndex("CREATE CUSTOM INDEX ON %s(category) USING 'StorageAttachedIndex'");
        disableCompaction();
        execute("INSERT INTO %s (pk, ck, category) VALUES (1, 0, 'a')");
        execute("INSERT INTO %s (pk, ck, category) VALUES (1, 1, 'a')");
        execute("INSERT INTO %s (pk, ck, category) VALUES (2, 0, 'b')");
        // Range tombstone covering both rows of pk 1; like partition deletions, range tombstones never reach the
        // memtable index counters
        execute("DELETE FROM %s WHERE pk = 1 AND ck >= 0");

        long conflictScansBefore = GroupScanExecutor.exactConflictScans();
        assertRows(execute(EXACT_QUERY), row("b", 1L));
        assertThat(GroupScanExecutor.exactConflictScans()).isGreaterThan(conflictScansBefore);
        assertExactAgreesWithGroundTruth();
    }

    /**
     * Regression test (review round 2, M8): memtables have no bloom filter, and with a random partitioner even
     * a handful of live rows span essentially the whole ring, so range containment alone made every sstable
     * posting "possibly stale" as soon as any memtable row existed — overflowing {@code max_conflict_rows} on
     * any large table with a live memtable, i.e. the steady state of a running node. The per-key
     * {@code Memtable#getPartition} containment check keeps unrelated sstable postings clean.
     */
    @Test
    public void testLiveMemtableDoesNotDivertUnrelatedSstablePostings()
    {
        createTableAndIndex();
        for (int i = 0; i < 400; i++)
            execute("INSERT INTO %s (pk, ck, category) VALUES (?, ?, ?)", i, 0, "cat" + (i % 3));
        flush();
        // A handful of fresh rows in the live memtable, on partition keys the sstable does not contain
        for (int i = 1000; i < 1005; i++)
            execute("INSERT INTO %s (pk, ck, category) VALUES (?, ?, ?)", i, 0, "cat" + (i % 3));

        // With divert-everything containment this failed with AGGREGATION_PUSHDOWN_MAX_CONFLICT_ROWS_EXCEEDED
        // (400 sstable postings offered against a budget of 50); with per-key containment none of the sstable
        // postings conflicts and the query succeeds and agrees with mode 'rows'.
        assertRows(execute(SELECTION + " GROUP BY category" +
                           " WITH aggregation_options = {'mode':'index', 'staleness':'exact', 'max_conflict_rows':'50'}"),
                   groundTruth());

        // ... and a genuine memtable overwrite of sstable rows is still detected per key
        execute("INSERT INTO %s (pk, ck, category) VALUES (0, 0, 'moved')");
        assertRows(execute(SELECTION + " GROUP BY category" +
                           " WITH aggregation_options = {'mode':'index', 'staleness':'exact', 'max_conflict_rows':'50'}"),
                   groundTruth());
    }

    /**
     * Once the conflict sink overflows {@code max_conflict_rows}, the whole scan result is discarded for the
     * clear over-limit failure: the posting walks must stop offering keys (each sstable posting costs a primary
     * key map lookup) instead of resolving every possibly-stale posting of every source for nothing.
     */
    @Test
    public void testConflictOverflowShortCircuitsScan()
    {
        createTableAndIndex();
        int rows = 400;
        for (int i = 0; i < rows; i++)
            execute("INSERT INTO %s (pk, ck, category) VALUES (?, ?, ?)", i, 0, "orig");
        flush();
        // Overwrite every row into another group: all 2 * rows postings of the two sources are possibly stale
        for (int i = 0; i < rows; i++)
            execute("INSERT INTO %s (pk, ck, category) VALUES (?, ?, ?)", i, 0, "moved");

        long offeredBefore = GroupScanExecutor.conflictKeysOffered();
        assertThatThrownBy(() -> execute(SELECTION + " GROUP BY category" +
                                         " WITH aggregation_options = {'mode':'index', 'staleness':'exact', 'max_conflict_rows':'5'}"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("max_conflict_rows = 5")
            .hasMessageContaining("mode 'rows'");
        long offered = GroupScanExecutor.conflictKeysOffered() - offeredBefore;
        // The sink overflows at limit + 1 = 6 offered keys; the scan must bail out right there rather than offer
        // all 800 possibly-stale postings (small slack for per-source loop granularity)
        assertThat(offered).isGreaterThan(5L);
        assertThat(offered).isLessThanOrEqualTo(20L);
    }

    @Test
    public void testExpiredTtlDataIsExact() throws Throwable
    {
        createTableAndIndex();
        execute("INSERT INTO %s (pk, ck, category) VALUES (1, 1, 'apple')");
        execute("INSERT INTO %s (pk, ck, category) VALUES (2, 1, 'apple') USING TTL 1");
        execute("INSERT INTO %s (pk, ck, category) VALUES (3, 1, 'banana')");
        flush();

        Thread.sleep(1500); // let the TTL expire

        // The sstable postings still list the expired row; exact mode must not count it
        assertExactAgreesWithGroundTruth();
        assertRows(execute(EXACT_QUERY), row("apple", 1L), row("banana", 1L));
    }
}
