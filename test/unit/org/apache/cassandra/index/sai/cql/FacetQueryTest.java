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

import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.junit.Test;

import org.apache.cassandra.cql3.CQLStatement;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.ColumnSpecification;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.facets.FacetQueryPlan;
import org.apache.cassandra.cql3.facets.FacetReducer;
import org.apache.cassandra.cql3.facets.FacetSpec;
import org.apache.cassandra.cql3.selection.Selectable;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.aggregation.AggregationOptions;
import org.apache.cassandra.index.sai.aggregation.GroupScanExecutor;
import org.apache.cassandra.index.sai.aggregation.facets.FacetScanExecutor;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the first slice of the Stage 2 facet engine:
 * {@code SELECT <root aggregates> FROM t FACET <name> AS terms(<col>, <N>) AGGREGATE (...) [FACET ...]}.
 * <p>
 * The documented result shape (see {@code FacetQueryPlan}): a single result set with columns
 * {@code facet text, key text, count bigint[, min text][, max text]}; the implicit root facet row (facet = "",
 * key = null, the plain selection aggregates) first, then one block per facet in declaration order, buckets ranked
 * by descending count with ascending key as the deterministic tie-break.
 */
public class FacetQueryTest extends SAITester
{
    /** A row of the test data set: (pk, ck, brand, vendor). */
    private static final class TestRow
    {
        final int pk;
        final int ck;
        final String brand;
        final String vendor;

        TestRow(int pk, int ck, String brand, String vendor)
        {
            this.pk = pk;
            this.ck = ck;
            this.brand = brand;
            this.vendor = vendor;
        }
    }

    private void createTableAndIndexes()
    {
        createTable("CREATE TABLE %s (pk int, ck int, brand text, vendor text, notes text, tag text, price int, " +
                    "PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(brand) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(vendor) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(price) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(notes) USING 'StorageAttachedIndex' " +
                    "WITH OPTIONS = {'index_analyzer': 'standard'}");
        disableCompaction();
    }

    private void insert(List<TestRow> rows, int pk, int ck, String brand, String vendor)
    {
        execute("INSERT INTO %s (pk, ck, brand, vendor, notes, tag, price) VALUES (?, ?, ?, ?, ?, ?, ?)",
                pk, ck, brand, vendor, "some notes", "t" + pk, pk);
        rows.removeIf(r -> r.pk == pk && r.ck == ck);
        rows.add(new TestRow(pk, ck, brand, vendor));
    }

    /** Per-value row counts of a column over the live data set (rows with a null value do not contribute). */
    private static TreeMap<String, Long> counts(List<TestRow> rows, Function<TestRow, String> column)
    {
        TreeMap<String, Long> counts = new TreeMap<>();
        for (TestRow row : rows)
        {
            String value = column.apply(row);
            if (value != null)
                counts.merge(value, 1L, Long::sum);
        }
        return counts;
    }

    /** The documented bucket order: descending count, ascending key tie-break. */
    private static List<Map.Entry<String, Long>> ranked(TreeMap<String, Long> counts)
    {
        List<Map.Entry<String, Long>> ranked = new ArrayList<>(counts.entrySet());
        ranked.sort(Comparator.comparingLong((Map.Entry<String, Long> e) -> -e.getValue())
                              .thenComparing(Map.Entry::getKey));
        return ranked;
    }

    /**
     * Ground truth for a single-facet query with the plain {@code count(*), min/max(col)} selection: root row
     * first, then the top-N buckets. When {@code minMax} the facet requests min/max (both the bucket key itself).
     */
    private static Object[][] expectedRows(List<TestRow> rows, Function<TestRow, String> column,
                                           String facetName, int n, boolean minMax, boolean rootMinMax)
    {
        TreeMap<String, Long> counts = counts(rows, column);
        long total = counts.values().stream().mapToLong(Long::longValue).sum();

        List<Object[]> result = new ArrayList<>();
        if (minMax || rootMinMax)
            result.add(row("", null, total,
                           rootMinMax && !counts.isEmpty() ? counts.firstKey() : null,
                           rootMinMax && !counts.isEmpty() ? counts.lastKey() : null));
        else
            result.add(row("", null, total));

        for (Map.Entry<String, Long> bucket : ranked(counts).subList(0, Math.min(n, counts.size())))
        {
            if (minMax || rootMinMax)
                result.add(row(facetName, bucket.getKey(), bucket.getValue(),
                               minMax ? bucket.getKey() : null,
                               minMax ? bucket.getKey() : null));
            else
                result.add(row(facetName, bucket.getKey(), bucket.getValue()));
        }
        return result.toArray(new Object[0][]);
    }

    /** Executes through the distributed (StorageProxy) read path at the given consistency level. */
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

    private static final String BRANDS_QUERY =
        "SELECT count(*) FROM %s FACET brands AS terms(brand, 10) AGGREGATE (count(*))";

    /**
     * Regression test (review round 2, M15): auxiliary facets (ordinal >= 1) bypass the regular query-plan
     * queryability gate, and the facet index resolution predicates used to omit isIndexQueryable — a facet on a
     * column whose index build was still running silently undercounted from the partially built index. The
     * resolution must refuse the non-queryable index with a clear error instead.
     */
    @Test
    public void testNonQueryableFacetIndexFailsClearly()
    {
        createTableAndIndexes();
        execute("INSERT INTO %s (pk, ck, brand, vendor) VALUES (1, 1, 'b1', 'v1')");
        execute("INSERT INTO %s (pk, ck, brand, vendor) VALUES (2, 1, 'b2', 'v2')");
        flush();

        // vendor is the second facet: it resolves through the auxiliary-facet path, not the query plan
        String query = "SELECT count(*) FROM %s" +
                       " FACET brands AS terms(brand, 10) AGGREGATE (count(*))" +
                       " FACET vendors AS terms(vendor, 10) AGGREGATE (count(*))";
        assertRows(execute(query),
                   row("", null, 2L),
                   row("brands", "b1", 1L),
                   row("brands", "b2", 1L),
                   row("vendors", "v1", 1L),
                   row("vendors", "v2", 1L));

        SecondaryIndexManager indexManager = getCurrentColumnFamilyStore().indexManager;
        Index vendorIndex = indexManager.listIndexes()
                                        .stream()
                                        .filter(index -> index.getIndexMetadata().name.contains("vendor"))
                                        .findFirst()
                                        .orElseThrow();
        indexManager.makeIndexNonQueryable(vendorIndex, Index.Status.FULL_REBUILD_STARTED);
        try
        {
            assertThatThrownBy(() -> execute(query))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("queryable");
        }
        finally
        {
            indexManager.makeIndexQueryable(vendorIndex, Index.Status.BUILD_SUCCEEDED);
        }
    }

    private void assertBrandFacets(List<TestRow> rows)
    {
        assertRows(execute(BRANDS_QUERY), expectedRows(rows, r -> r.brand, "brands", 10, false, false));
    }

    @Test
    public void testTermsFacetThroughWriteLifecycle()
    {
        createTableAndIndexes();
        List<TestRow> rows = new ArrayList<>();

        // Memtable only
        insert(rows, 1, 1, "apple", "v1");
        insert(rows, 1, 2, "banana", "v2");
        insert(rows, 2, 1, "apple", "v1");
        insert(rows, 3, 1, "cherry", "v3");
        assertBrandFacets(rows);

        // Flushed to a single sstable
        flush();
        assertBrandFacets(rows);

        // Mixed memtable + sstable with overlapping buckets; a null brand contributes to no bucket and, per the
        // documented Stage-1-inherited root count semantics, not to the root count either (no index entry)
        insert(rows, 4, 1, "banana", "v1");
        insert(rows, 5, 1, null, "v2");
        insert(rows, 6, 1, "date", "v3");
        assertBrandFacets(rows);

        // Multiple sstables with overlapping buckets
        flush();
        insert(rows, 7, 1, "apple", "v2");
        insert(rows, 8, 1, "cherry", "v1");
        flush();
        assertBrandFacets(rows);

        // Mixed memtable + multiple sstables
        insert(rows, 9, 1, "banana", "v2");
        assertBrandFacets(rows);

        // Compacted to a single sstable
        flush();
        compact();
        assertBrandFacets(rows);
    }

    @Test
    public void testMultipleFacetsAndRootAggregates()
    {
        createTableAndIndexes();
        List<TestRow> rows = new ArrayList<>();
        insert(rows, 1, 1, "apple", "v1");
        insert(rows, 2, 1, "apple", "v2");
        insert(rows, 3, 1, "banana", "v1");
        flush();
        insert(rows, 4, 1, "banana", "v1");
        insert(rows, 5, 1, "cherry", "v2");

        TreeMap<String, Long> brandCounts = counts(rows, r -> r.brand);
        TreeMap<String, Long> vendorCounts = counts(rows, r -> r.vendor);

        // Two facets in one statement; the brands facet requests min/max (free: the bucket key itself), the
        // vendors facet only counts, so its min/max cells are null. The root row renders the plain selection:
        // count(*) plus min/max of the faceted brand column (the global term bounds of the brand scan).
        List<Object[]> expected = new ArrayList<>();
        expected.add(row("", null, 5L, brandCounts.firstKey(), brandCounts.lastKey()));
        for (Map.Entry<String, Long> bucket : ranked(brandCounts))
            expected.add(row("brands", bucket.getKey(), bucket.getValue(), bucket.getKey(), bucket.getKey()));
        for (Map.Entry<String, Long> bucket : ranked(vendorCounts))
            expected.add(row("vendors", bucket.getKey(), bucket.getValue(), null, null));

        assertRows(execute("SELECT count(*), min(brand), max(brand) FROM %s " +
                           "FACET brands AS terms(brand, 10) AGGREGATE (count(*), min(brand), max(brand)) " +
                           "FACET vendors AS terms(vendor, 5) AGGREGATE (count(*)) " +
                           "WITH aggregation_options = {'staleness':'exact'}"),
                   expected.toArray(new Object[0][]));
    }

    @Test
    public void testResultSetShape()
    {
        createTableAndIndexes();
        insert(new ArrayList<>(), 1, 1, "apple", "v1");

        // Without min/max metrics: facet, key, count
        UntypedResultSet result = execute(BRANDS_QUERY);
        List<ColumnSpecification> columns = result.metadata();
        assertThat(columns).hasSize(3);
        assertThat(columns.get(0).name.toString()).isEqualTo("facet");
        assertThat(columns.get(0).type).isEqualTo(UTF8Type.instance);
        assertThat(columns.get(1).name.toString()).isEqualTo("key");
        assertThat(columns.get(1).type).isEqualTo(UTF8Type.instance);
        assertThat(columns.get(2).name.toString()).isEqualTo("count");
        assertThat(columns.get(2).type).isEqualTo(LongType.instance);

        // The facet discriminator: "" for the implicit root row, then the facet names in declaration order
        List<String> discriminators = new ArrayList<>();
        for (UntypedResultSet.Row row : result)
            discriminators.add(row.getString("facet"));
        assertThat(discriminators).containsExactly("", "brands");

        // With min/max requested somewhere: facet, key, count, min, max
        UntypedResultSet withMinMax = execute("SELECT count(*) FROM %s " +
                                              "FACET brands AS terms(brand, 10) AGGREGATE (count(*), min(brand), max(brand))");
        List<ColumnSpecification> minMaxColumns = withMinMax.metadata();
        assertThat(minMaxColumns).hasSize(5);
        assertThat(minMaxColumns.get(3).name.toString()).isEqualTo("min");
        assertThat(minMaxColumns.get(4).name.toString()).isEqualTo("max");
    }

    @Test
    public void testTopNTruncationAndTieBreak()
    {
        // Skewed multi-sstable data: each sstable's local ranking differs from the global one, so a scan that
        // truncated per sstable would resolve a wrong top-N. The replica scan k-way merges all sstable segments
        // and memtables of its range BEFORE truncating to shard_size, so on a single node the top-N is exact even
        // with N far below the distinct bucket count. (The cross-range error bound is covered by
        // testCoordinatorReduceAndErrorBound.)
        long previous = SegmentBuilder.updateLastValidSegmentRowId(7); // several segments per sstable, too
        try
        {
            createTableAndIndexes();
            List<TestRow> rows = new ArrayList<>();
            int pk = 0;

            // sstable 1: 'rare' looks dominant locally
            for (int i = 0; i < 8; i++)
                insert(rows, pk++, 0, "rare", "v1");
            for (int i = 0; i < 30; i++)
                insert(rows, pk++, 0, "cat" + (i % 10), "v1");
            flush();

            // sstable 2 + memtable: 'common' wins globally, spread thin across sources
            for (int i = 0; i < 6; i++)
                insert(rows, pk++, 0, "common", "v1");
            for (int i = 0; i < 30; i++)
                insert(rows, pk++, 0, "cat" + (i % 10), "v1");
            flush();
            for (int i = 0; i < 5; i++)
                insert(rows, pk++, 0, "common", "v1");

            // 12 distinct brands, ask for top 3: common=11, rare=8, then cat0=6 (counts 6,6,... tie broken by key)
            assertRows(execute("SELECT count(*) FROM %s FACET top AS terms(brand, 3) AGGREGATE (count(*))"),
                       expectedRows(rows, r -> r.brand, "top", 3, false, false));

            // Deterministic tie-break: with N cutting through a group of equal counts, the smaller keys win
            assertRows(execute("SELECT count(*) FROM %s FACET top AS terms(brand, 5) AGGREGATE (count(*))"),
                       expectedRows(rows, r -> r.brand, "top", 5, false, false));
        }
        finally
        {
            SegmentBuilder.updateLastValidSegmentRowId(previous);
        }
    }

    /**
     * Regression tests (review round 2, n7): facet scans used to reuse only the captured-emptiness half of
     * the memtable race defense — a write racing the scan could double-count (the flushed posting via the
     * fast path AND the live memtable iterator under the new value) with no rerun. Facet passes are now
     * seqlock-validated and retried with a fresh analysis, exactly like the group pushdown scan.
     */
    @Test
    public void testExactStalenessValidationRerunOnRacingWrite()
    {
        createTableAndIndexes();
        execute("INSERT INTO %s (pk, ck, brand, vendor) VALUES (1, 1, 'apple', 'v1')");
        flush();
        // non-empty live memtable
        execute("INSERT INTO %s (pk, ck, brand, vendor) VALUES (2, 1, 'mango', 'v1')");

        long rerunsBefore = FacetScanExecutor.facetValidationReruns();
        // the racing write lands after the facet's first-pass analysis captured its fingerprints: without the
        // rerun this could count pk 1 twice (sstable fast path under 'apple', live memtable under 'banana')
        FacetScanExecutor.setAfterAnalysisHook(
            () -> execute("INSERT INTO %s (pk, ck, brand, vendor) VALUES (1, 1, 'banana', 'v1')"));
        try
        {
            assertRows(execute(BRANDS_QUERY + " WITH aggregation_options = {'staleness':'exact'}"),
                       row("", null, 2L),
                       row("brands", "banana", 1L),
                       row("brands", "mango", 1L));
        }
        finally
        {
            FacetScanExecutor.setAfterAnalysisHook(null);
        }
        assertThat(FacetScanExecutor.facetValidationReruns()).isGreaterThan(rerunsBefore);
    }

    /**
     * A raced pass's SPURIOUS budget overflow must be discarded and retried, not shipped as a marker (n7
     * review, finding 1): the racing update surfaces pk 1 under both its stale sstable term (t01) and its new
     * memtable term (t14), pushing the torn pass's bucket count to 14 > max_buckets = 13; the live truth is
     * exactly 13 buckets and the fresh-analysis retry returns it.
     */
    @Test
    public void testRacedPassSpuriousBudgetOverflowRetries()
    {
        createTableAndIndexes();
        for (int pk = 1; pk <= 13; pk++)
            execute("INSERT INTO %s (pk, ck, brand, vendor) VALUES (?, 1, ?, 'v1')", pk, String.format("t%02d", pk));
        flush();
        // live memtable row on an existing term, so the view is not provably clean (conflict-mode scan)
        execute("INSERT INTO %s (pk, ck, brand, vendor) VALUES (100, 1, 't05', 'v1')");

        long rerunsBefore = FacetScanExecutor.facetValidationReruns();
        FacetScanExecutor.setAfterAnalysisHook(
            () -> execute("INSERT INTO %s (pk, ck, brand, vendor) VALUES (1, 1, 't14', 'v1')"));
        try
        {
            // top-2 reduce: t05 has 2 rows, ties on count 1 break to the smallest key (t02: t01 was renamed away)
            assertRows(execute("SELECT count(*) FROM %s FACET brands AS terms(brand, 2) AGGREGATE (count(*))" +
                               " WITH aggregation_options = {'staleness':'exact', 'max_buckets':'13'}"),
                       row("", null, 14L),
                       row("brands", "t05", 2L),
                       row("brands", "t02", 1L));
        }
        finally
        {
            FacetScanExecutor.setAfterAnalysisHook(null);
        }
        assertThat(FacetScanExecutor.facetValidationReruns()).isGreaterThan(rerunsBefore);
    }

    /** The divert-all fallback of the facet validation retry loop, under a write racing every pass. */
    @Test
    public void testExactStalenessSustainedRacingFallsBackToDivertAll()
    {
        createTableAndIndexes();
        for (int pk = 0; pk < 10; pk++)
            execute("INSERT INTO %s (pk, ck, brand, vendor) VALUES (?, 1, ?, 'v1')", pk, "b" + (pk % 2));
        flush();
        execute("INSERT INTO %s (pk, ck, brand, vendor) VALUES (100, 1, 'live', 'v1')");

        long rerunsBefore = FacetScanExecutor.facetValidationReruns();
        AtomicInteger injected = new AtomicInteger();
        Runnable inject = () -> execute("INSERT INTO %s (pk, ck, brand, vendor) VALUES (?, 1, 'racer', 'v1')",
                                        200 + injected.getAndIncrement());
        FacetScanExecutor.setAfterAnalysisHook(inject);
        FacetScanExecutor.setAfterRetryAnalysisHook(inject);
        try
        {
            // 11 pre-existing rows (10 flushed + 1 live) + the injected 'racer' rows, all visible to the
            // final divert-all pass
            assertRows(execute(BRANDS_QUERY + " WITH aggregation_options = {'staleness':'exact'}"),
                       row("", null, 11L + GroupScanExecutor.MAX_EXACT_SCAN_PASSES),
                       row("brands", "b0", 5L),
                       row("brands", "b1", 5L),
                       row("brands", "racer", (long) GroupScanExecutor.MAX_EXACT_SCAN_PASSES),
                       row("brands", "live", 1L));
        }
        finally
        {
            FacetScanExecutor.setAfterAnalysisHook(null);
            FacetScanExecutor.setAfterRetryAnalysisHook(null);
        }
        assertThat(FacetScanExecutor.facetValidationReruns() - rerunsBefore)
            .isEqualTo(GroupScanExecutor.MAX_EXACT_SCAN_PASSES);
        assertThat(injected.get()).isEqualTo(GroupScanExecutor.MAX_EXACT_SCAN_PASSES);
    }

    @Test
    public void testExactStalenessUnderOverwritesAndDeletes()
    {
        createTableAndIndexes();
        List<TestRow> rows = new ArrayList<>();
        insert(rows, 1, 1, "apple", "v1");
        insert(rows, 2, 1, "apple", "v1");
        insert(rows, 3, 1, "banana", "v1");
        flush();

        // Overwrite pk=1 from 'apple' to 'banana': the flushed index still lists pk=1 under 'apple'
        execute("INSERT INTO %s (pk, ck, brand, vendor) VALUES (1, 1, 'banana', 'v1')");
        rows.removeIf(r -> r.pk == 1 && r.ck == 1);
        rows.add(new TestRow(1, 1, "banana", "v1"));

        // ... and delete pk=2 entirely, then flush the tombstone next to the stale posting
        execute("DELETE FROM %s WHERE pk = 2 AND ck = 1");
        rows.removeIf(r -> r.pk == 2 && r.ck == 1);
        flush();

        // The default staleness 'exact' resolves the conflicted keys through the reconciling read path: ground
        // truth equality despite the stale postings
        assertBrandFacets(rows);
        assertRows(execute(BRANDS_QUERY + " WITH aggregation_options = {'staleness':'exact'}"),
                   expectedRows(rows, r -> r.brand, "brands", 10, false, false));

        // 'assume_immutable' trusts the postings: the stale 'apple' postings of the overwritten pk=1 and the
        // deleted pk=2 over-count (asserted on purpose: this is the documented behavior of the assertion), and the
        // tripwire warns about the risk. Note the equal-count tie 'apple'/'banana' breaking to the smaller key.
        ClientWarn.instance.captureWarnings();
        assertRows(execute(BRANDS_QUERY + " WITH aggregation_options = {'staleness':'assume_immutable'}"),
                   row("", null, 4L),
                   row("brands", "apple", 2L),
                   row("brands", "banana", 2L));
        List<String> warnings = ClientWarn.instance.getWarnings();
        ClientWarn.instance.resetWarnings();
        assertThat(warnings).isNotNull();
        assertThat(warnings).anyMatch(w -> w.contains("over-count"));

        // Compaction reconciles the row versions, making both stalenesses exact again
        compact();
        assertBrandFacets(rows);
        assertRows(execute(BRANDS_QUERY + " WITH aggregation_options = {'staleness':'assume_immutable'}"),
                   expectedRows(rows, r -> r.brand, "brands", 10, false, false));
    }

    @Test
    public void testTokenRangeRestriction()
    {
        createTableAndIndexes();
        List<TestRow> rows = new ArrayList<>();
        for (int i = 0; i < 30; i++)
            insert(rows, i, 0, "cat" + (i % 4), "v" + (i % 3));
        flush();
        for (int i = 30; i < 60; i++)
            insert(rows, i, 0, "cat" + (i % 5), "v" + (i % 3));

        // Ground truth for the token-restricted subset via a plain range scan
        TreeMap<String, Long> expected = new TreeMap<>();
        long total = 0;
        for (UntypedResultSet.Row row : execute("SELECT brand FROM %s WHERE token(pk) > token(17)"))
        {
            expected.merge(row.getString("brand"), 1L, Long::sum);
            total++;
        }

        List<Object[]> expectedRows = new ArrayList<>();
        expectedRows.add(row("", null, total));
        for (Map.Entry<String, Long> bucket : ranked(expected))
            expectedRows.add(row("brands", bucket.getKey(), bucket.getValue()));

        assertRows(execute("SELECT count(*) FROM %s WHERE token(pk) > token(17) " +
                           "FACET brands AS terms(brand, 10) AGGREGATE (count(*))"),
                   expectedRows.toArray(new Object[0][]));
    }

    @Test
    public void testEmptyTable()
    {
        createTableAndIndexes();
        assertRows(execute(BRANDS_QUERY), row("", null, 0L));
        assertRows(execute("SELECT count(*), min(brand), max(brand) FROM %s " +
                           "FACET brands AS terms(brand, 10) AGGREGATE (count(*), min(brand), max(brand))"),
                   row("", null, 0L, null, null));
    }

    /**
     * Unit-level coverage of the coordinator's final reduce across simulated token ranges, including the case the
     * single-node CQL tests cannot produce: per-range top-shard_size truncation under-covering the global top-N.
     * Documents the error-bound behavior: each truncating range ships its smallest kept bucket count, the reducer
     * sums them, and the result bounds both the under-estimation of any merged bucket and the count of any missed
     * bucket. With OpenSearch semantics, exactness is only guaranteed when no contributing range truncated.
     */
    @Test
    public void testCoordinatorReduceAndErrorBound()
    {
        createTableAndIndexes();
        FacetQueryPlan plan = prepareFacetPlan("brands", "brand", 2, null);

        FacetReducer reducer = new FacetReducer(plan);

        // Simulated range A (truncated: kept its top 2 of many buckets, smallest kept count 9):
        reducer.accumulate(FacetScanExecutor.KIND_BUCKET, ByteBufferUtil.bytes("a"), 10);
        reducer.accumulate(FacetScanExecutor.KIND_BUCKET, ByteBufferUtil.bytes("b"), 9);
        reducer.accumulate(FacetScanExecutor.KIND_TOTAL, null, 40);
        reducer.accumulate(FacetScanExecutor.KIND_ERROR_BOUND, null, 9);

        // Simulated range B (not truncated): bucket 'c' dominates locally
        reducer.accumulate(FacetScanExecutor.KIND_BUCKET, ByteBufferUtil.bytes("c"), 8);
        reducer.accumulate(FacetScanExecutor.KIND_BUCKET, ByteBufferUtil.bytes("a"), 1);
        reducer.accumulate(FacetScanExecutor.KIND_TOTAL, null, 9);

        // The merged top-2 is a=11, b=9 by the shipped partials. Range A dropped buckets with counts <= 9, so 'c'
        // (8 shipped from B) could hold up to 8 + 9 = 17 rows in truth: the error bound quantifies exactly that.
        assertThat(reducer.errorBound(0)).isEqualTo(9);

        var result = reducer.result(getCurrentColumnFamilyStore().metadata());
        assertThat(result.size()).isEqualTo(3); // root + top 2
        assertThat(UTF8Type.instance.compose(result.rows.get(1).get(1))).isEqualTo("a");
        assertThat(LongType.instance.compose(result.rows.get(1).get(2))).isEqualTo(11L);
        assertThat(UTF8Type.instance.compose(result.rows.get(2).get(1))).isEqualTo("b");
        assertThat(LongType.instance.compose(result.rows.get(2).get(2))).isEqualTo(9L);
        // Root count = sum of the range totals of the first facet's scans
        assertThat(LongType.instance.compose(result.rows.get(0).get(2))).isEqualTo(49L);
    }

    @Test
    public void testMaxBucketsBreach()
    {
        createTableAndIndexes();
        for (int i = 0; i < 20; i++)
            execute("INSERT INTO %s (pk, ck, brand) VALUES (?, 0, ?)", i, "cat" + i);

        // Preparation-time breach: the per-replica shard_size over-fetch alone may exceed the budget
        assertThatThrownBy(() -> execute(BRANDS_QUERY + " WITH aggregation_options = {'max_buckets':'5'}"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("max_buckets = 5");
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET brands AS terms(brand, 100000) AGGREGATE (count(*))"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("max_buckets");

        // Final-reduce breach: more distinct merged (facet, key) buckets across ranges than the budget allows.
        // terms(col, 1) has shard_size 11, so max_buckets 12 passes preparation; 13 distinct buckets then breach.
        FacetQueryPlan plan = prepareFacetPlan("brands", "brand", 1,
                                               AggregationOptions.fromMap(Map.of("max_buckets", "12")));
        FacetReducer reducer = new FacetReducer(plan);
        assertThatThrownBy(() ->
        {
            for (int i = 0; i < 13; i++)
                reducer.accumulate(FacetScanExecutor.KIND_BUCKET, ByteBufferUtil.bytes(String.format("key%02d", i)), 1);
        }).isInstanceOf(InvalidRequestException.class)
          .hasMessageContaining("max_buckets = 12");

        // A within-budget query on the same data is fine (20 distinct buckets, top 10 returned)
        UntypedResultSet result = execute(BRANDS_QUERY);
        assertThat(result.size()).isEqualTo(11); // root + 10 buckets
    }

    /**
     * The facet reduce rejects marker bits it does not know how to interpret instead of silently discarding them:
     * an unknown bit may flag a condition that invalidates the shipped partials (e.g. a newer replica aborted the
     * scan for a reason this coordinator does not know), and ignoring it could surface a partial or empty result
     * as if it were complete.
     */
    @Test
    public void testUnknownMarkerBitsRejected()
    {
        createTableAndIndexes();
        FacetQueryPlan plan = prepareFacetPlan("brands", "brand", 2, null);

        // Known marker/tripwire bits keep reducing normally (the tripwire renders a warning, not an error)
        FacetReducer clean = new FacetReducer(plan);
        clean.accumulate(FacetScanExecutor.KIND_BUCKET, ByteBufferUtil.bytes("a"), 1);
        clean.accumulateMarker(GroupScanExecutor.RISK_TOMBSTONES);
        ClientWarn.instance.captureWarnings();
        try
        {
            assertThat(clean.result(getCurrentColumnFamilyStore().metadata()).size()).isEqualTo(2); // root + bucket
        }
        finally
        {
            ClientWarn.instance.resetWarnings();
        }

        // A response row carrying a marker bit outside the facet channel's known mask fails the query
        FacetReducer reducer = new FacetReducer(plan);
        reducer.accumulate(FacetScanExecutor.KIND_BUCKET, ByteBufferUtil.bytes("a"), 1);
        reducer.accumulateMarker(Long.highestOneBit(FacetScanExecutor.KNOWN_MARKER_BITS) << 1);
        assertThatThrownBy(() -> reducer.result(getCurrentColumnFamilyStore().metadata()))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("unknown to this coordinator");
    }

    @Test
    public void testValidationMatrix()
    {
        createTableAndIndexes();
        execute("INSERT INTO %s (pk, ck, brand, vendor, notes, tag, price) VALUES (1, 1, 'a', 'v', 'n', 't', 1)");

        // Unknown facet function, with the supported list in the error (histogram/range are valid since slice 2)
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET f AS percentiles(price, 50) AGGREGATE (count(*))"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("Unknown facet function 'percentiles'")
            .hasMessageContaining("terms")
            .hasMessageContaining("histogram")
            .hasMessageContaining("range");

        // Bad terms arguments
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET f AS terms(brand) AGGREGATE (count(*))"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("exactly two arguments");
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET f AS terms(brand, 0) AGGREGATE (count(*))"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("positive integer");
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET f AS terms(nosuchcol, 5) AGGREGATE (count(*))"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("undefined column");

        // Column restrictions: non-indexed, analyzed, numeric, primary key
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET f AS terms(tag, 5) AGGREGATE (count(*))"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("non-analyzed literal SAI index");
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET f AS terms(notes, 5) AGGREGATE (count(*))"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("non-analyzed literal SAI index");
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET f AS terms(price, 5) AGGREGATE (count(*))"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("text/ascii");
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET f AS terms(pk, 5) AGGREGATE (count(*))"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("regular");

        // Unsupported facet aggregates (sum/avg and min/max over non-bucket columns are later slices)
        for (String aggregate : new String[]{ "sum(price)", "avg(price)", "min(vendor)", "max(price)", "count(vendor)" })
        {
            assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET f AS terms(brand, 5) AGGREGATE (" + aggregate + ")"))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("unsupported aggregate");
        }

        // Unsupported root selections: non-aggregates and aggregates over non-faceted columns
        for (String selection : new String[]{ "pk", "brand", "sum(price)", "min(vendor)", "*" })
        {
            assertThatThrownBy(() -> execute("SELECT " + selection + " FROM %s FACET f AS terms(brand, 5) AGGREGATE (count(*))"))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("root facet");
        }

        // Duplicate facet names
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s " +
                                         "FACET f AS terms(brand, 5) AGGREGATE (count(*)) " +
                                         "FACET f AS terms(vendor, 5) AGGREGATE (count(*))"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("Duplicate facet name 'f'");

        // Combinations with other query shapes
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET f AS terms(brand, 5) AGGREGATE (count(*)) GROUP BY pk"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessage(SelectStatement.FACET_WITH_GROUP_BY_ERROR);
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET f AS terms(brand, 5) AGGREGATE (count(*)) ORDER BY brand ASC"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessage(SelectStatement.FACET_WITH_ORDER_BY_ERROR);
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET f AS terms(brand, 5) AGGREGATE (count(*)) LIMIT 5"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessage(SelectStatement.FACET_WITH_LIMIT_ERROR);
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET f AS terms(brand, 5) AGGREGATE (count(*)) PER PARTITION LIMIT 5"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessage(SelectStatement.FACET_WITH_PER_PARTITION_LIMIT_ERROR);
        assertThatThrownBy(() -> execute("SELECT DISTINCT pk FROM %s FACET f AS terms(brand, 5) AGGREGATE (count(*))"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessage(SelectStatement.FACET_WITH_DISTINCT_ERROR);
        assertThatThrownBy(() -> execute("SELECT JSON count(*) FROM %s FACET f AS terms(brand, 5) AGGREGATE (count(*))"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessage(SelectStatement.FACET_WITH_JSON_ERROR);

        // WHERE restrictions other than token ranges are a later slice
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s WHERE vendor = 'v' FACET f AS terms(brand, 5) AGGREGATE (count(*))"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessage(SelectStatement.FACET_RESTRICTIONS_ERROR);
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s WHERE pk = 1 FACET f AS terms(brand, 5) AGGREGATE (count(*))"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessage(SelectStatement.FACET_RESTRICTIONS_ERROR);
        // ... including restrictions nested inside a parenthesized sub-expression (review round 2, M4): the
        // facet scan never consults the row filter, so an unvalidated restriction would be silently ignored
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s WHERE token(pk) > token(1) AND (vendor = 'v' AND tag = 't') " +
                                         "FACET f AS terms(brand, 5) AGGREGATE (count(*))"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessage(SelectStatement.FACET_RESTRICTIONS_ERROR);

        // Facet-inapplicable aggregation options
        assertThatThrownBy(() -> execute(BRANDS_QUERY + " WITH aggregation_options = {'mode':'index'}"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessage(FacetQueryPlan.MODE_OPTION_ERROR);
        assertThatThrownBy(() -> execute(BRANDS_QUERY + " WITH aggregation_options = {'max_groups':'10'}"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessage(FacetQueryPlan.MAX_GROUPS_OPTION_ERROR);
        assertThatThrownBy(() -> execute(BRANDS_QUERY + " WITH aggregation_options = {'staleness':'assume_immutable', 'max_conflict_rows':'10'}"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessage(FacetQueryPlan.MAX_CONFLICT_ROWS_STALENESS_ERROR);

        // ... and conversely, max_buckets requires FACET clauses
        assertThatThrownBy(() -> execute("SELECT brand, count(*) FROM %s GROUP BY brand " +
                                         "WITH aggregation_options = {'mode':'index', 'max_buckets':'10'}"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessage(AggregationOptions.MAX_BUCKETS_REQUIRES_FACETS_ERROR);
    }

    @Test
    public void testConsistencyLevelGate()
    {
        createTableAndIndexes();
        List<TestRow> rows = new ArrayList<>();
        insert(rows, 1, 1, "apple", "v1");
        insert(rows, 2, 1, "banana", "v1");
        flush();
        insert(rows, 3, 1, "apple", "v1");

        Object[][] expected = expectedRows(rows, r -> r.brand, "brands", 10, false, false);

        // The distributed path serializes the synthetic facet partials in a ReadResponse and reduces them at the
        // coordinator, at CL ONE / LOCAL_ONE
        assertRows(executeWithConsistency(BRANDS_QUERY, ConsistencyLevel.ONE), expected);
        assertRows(executeWithConsistency(BRANDS_QUERY, ConsistencyLevel.LOCAL_ONE), expected);

        // Higher consistency levels are rejected: partial facet buckets cannot be reconciled across replicas
        assertThatThrownBy(() -> executeWithConsistency(BRANDS_QUERY, ConsistencyLevel.QUORUM))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessage(String.format(SelectStatement.FACET_CL_ERROR, ConsistencyLevel.QUORUM));
        assertThatThrownBy(() -> executeWithConsistency(BRANDS_QUERY, ConsistencyLevel.ALL))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessage(String.format(SelectStatement.FACET_CL_ERROR, ConsistencyLevel.ALL));
        assertThatThrownBy(() -> executeWithConsistency(BRANDS_QUERY, ConsistencyLevel.SERIAL))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessage(String.format(SelectStatement.TOPK_CONSISTENCY_LEVEL_ERROR, ConsistencyLevel.SERIAL));
    }

    @Test
    public void testFacetKeywordRemainsUnreservedIdentifier()
    {
        // FACET is an unreserved keyword: existing schemas/statements using it as an identifier keep working
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, facet text, aggregate text)");
        createIndex("CREATE CUSTOM INDEX ON %s(facet) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (pk, facet, aggregate) VALUES (1, 'x', 'y')");
        execute("INSERT INTO %s (pk, facet, aggregate) VALUES (2, 'x', 'z')");

        assertRows(execute("SELECT facet, aggregate FROM %s WHERE pk = 1"), row("x", "y"));
        assertRows(execute("SELECT facet FROM %s WHERE facet = 'x'"), row("x"), row("x"));

        // ... and a facet named 'facet' over a column named 'facet' parses too
        assertRows(execute("SELECT count(*) FROM %s FACET facet AS terms(facet, 5) AGGREGATE (count(*))"),
                   row("", null, 2L), row("facet", "x", 2L));
    }

    @Test
    public void testTermsFacetWithAnalyzedAndUnanalyzedIndexesOnSameColumn()
    {
        // A column may legally carry both a non-analyzed and an analyzed SAI index. The replica must resolve the
        // facet bucket column to a SUPPORTING (non-analyzed) index, not to whichever index happens to be listed
        // first, regardless of index creation order.
        String nonAnalyzed = "CREATE CUSTOM INDEX ON %s(brand) USING 'StorageAttachedIndex'";
        String analyzed = "CREATE CUSTOM INDEX ON %s(brand) USING 'StorageAttachedIndex' " +
                          "WITH OPTIONS = {'index_analyzer': 'standard', 'equals_behaviour_when_analyzed': 'unsupported'}";
        for (boolean analyzedFirst : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (pk int, ck int, brand text, PRIMARY KEY (pk, ck))");
            createIndex(analyzedFirst ? analyzed : nonAnalyzed);
            createIndex(analyzedFirst ? nonAnalyzed : analyzed);

            execute("INSERT INTO %s (pk, ck, brand) VALUES (1, 1, 'apple')");
            execute("INSERT INTO %s (pk, ck, brand) VALUES (2, 1, 'apple')");
            execute("INSERT INTO %s (pk, ck, brand) VALUES (3, 1, 'banana')");
            flush();

            assertRows(execute(BRANDS_QUERY),
                       row("", null, 3L),
                       row("brands", "apple", 2L),
                       row("brands", "banana", 1L));

            // Deterministic predicate-level check (the CQL result above is only order-dependent evidence, as the
            // index listing order is an implementation detail): among the two contexts on the column, exactly the
            // non-analyzed one is eligible for terms facet scans
            List<IndexContext> contexts = new ArrayList<>();
            for (Index index : getCurrentColumnFamilyStore().indexManager.listIndexes())
            {
                if (index instanceof StorageAttachedIndex)
                    contexts.add(((StorageAttachedIndex) index).getIndexContext());
            }
            assertThat(contexts).hasSize(2);
            List<IndexContext> eligible = contexts.stream().filter(FacetScanExecutor::supportsTermsFacet).collect(Collectors.toList());
            assertThat(eligible).hasSize(1);
            assertThat(eligible.get(0).isAnalyzed()).isFalse();
        }
    }

    @Test
    public void testDuplicateRootAggregatesRejected()
    {
        // The result set renders a single root facet row, so a second count-bearing/min/max selectable would
        // silently shadow the first (last-wins): it must be rejected instead
        createTableAndIndexes();
        List<TestRow> rows = new ArrayList<>();
        insert(rows, 1, 1, "apple", "v1");
        insert(rows, 2, 1, "banana", "v2");

        String facets = " FROM %s FACET brands AS terms(brand, 5) AGGREGATE (count(*)) " +
                        "FACET vendors AS terms(vendor, 5) AGGREGATE (count(*))";

        // Duplicate count-bearing selectables, including count(*) combined with count(col)
        for (String selection : new String[]{ "count(*), count(brand)", "count(brand), count(*)",
                                              "count(brand), count(vendor)", "count(*), count(*)" })
        {
            assertThatThrownBy(() -> execute("SELECT " + selection + facets))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("at most one count aggregate");
        }

        // Duplicate min/max selectables, over the same and over different faceted columns
        assertThatThrownBy(() -> execute("SELECT count(*), min(brand), min(vendor)" + facets))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("at most one min aggregate");
        assertThatThrownBy(() -> execute("SELECT count(*), min(brand), min(brand)" + facets))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("at most one min aggregate");
        assertThatThrownBy(() -> execute("SELECT count(*), max(brand), max(vendor)" + facets))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("at most one max aggregate");
        assertThatThrownBy(() -> execute("SELECT count(*), max(vendor), max(vendor)" + facets))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("at most one max aggregate");

        // A single count-bearing selectable plus single min and max keep working
        assertRows(execute("SELECT count(vendor), min(brand), max(vendor)" + facets),
                   row("", null, 2L, "apple", "v2"),
                   row("brands", "apple", 1L, null, null),
                   row("brands", "banana", 1L, null, null),
                   row("vendors", "v1", 1L, null, null),
                   row("vendors", "v2", 1L, null, null));
    }

    /** Builds a single-terms-facet {@link FacetQueryPlan} against the current table for reducer-level tests. */
    private FacetQueryPlan prepareFacetPlan(String facetName, String column, int n, AggregationOptions options)
    {
        TableMetadata metadata = getCurrentColumnFamilyStore().metadata();
        FacetSpec.Raw raw = new FacetSpec.Raw(new ColumnIdentifier(facetName, false),
                                              new ColumnIdentifier("terms", false),
                                              List.of(FacetSpec.RawArg.column(new ColumnIdentifier(column, false)),
                                                      FacetSpec.RawArg.literal(Integer.toString(n))),
                                              List.of(Selectable.WithFunction.Raw.newCountRowsFunction()));
        List<Selectable> selectables = List.of(Selectable.WithFunction.Raw.newCountRowsFunction().prepare(metadata));
        return FacetQueryPlan.prepare(metadata, IndexRegistry.obtain(metadata), IndexHints.NONE,
                                      List.of(raw), selectables, options);
    }
}
