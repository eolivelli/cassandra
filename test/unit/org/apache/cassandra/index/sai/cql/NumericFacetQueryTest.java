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
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import org.junit.Test;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.aggregation.GroupScanExecutor;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.disk.v1.kdtree.BKDWriter;
import org.apache.cassandra.service.ClientWarn;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the numeric facet functions of the Stage 2 facet engine (W1-FACET-2):
 * {@code FACET <name> AS histogram(<col>, <interval>) AGGREGATE (count(*))} and
 * {@code FACET <name> AS range(<col>, <b0>, <b1>, ...) AGGREGATE (count(*))} over SAI kd-tree indexed numeric
 * columns.
 * <p>
 * Documented bucket semantics pinned here (see {@code NumericFacetFunction}):
 * <ul>
 *   <li>histogram buckets are {@code [floor(v/interval)*interval, ...)} — a true floor for negatives;</li>
 *   <li>range bounds {@code b0..bn} produce {@code n+1} half-open buckets {@code [b0,b1), ..., [bn, +inf)} with an
 *   unbounded last bucket; values below {@code b0} fall in no bucket (but count in the root total);</li>
 *   <li>empty buckets are omitted;</li>
 *   <li>buckets are returned in ascending key order (unlike terms facets, which rank by descending count), keys
 *   rendered as the text lower bound (epoch millis for timestamps, {@code Double.toString} for float/double).</li>
 * </ul>
 */
public class NumericFacetQueryTest extends SAITester
{
    private void createTableAndIndexes()
    {
        createTable("CREATE TABLE %s (pk int, ck int, price int, amount bigint, score double, ts timestamp, " +
                    "brand text, tag int, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(price) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(amount) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(score) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(ts) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(brand) USING 'StorageAttachedIndex'");
        disableCompaction();
    }

    /** Ground truth for a count-only histogram facet: root row + non-empty buckets in ascending key order. */
    private static Object[][] expectedHistogram(String facetName, List<Long> values, long interval)
    {
        TreeMap<Long, Long> buckets = new TreeMap<>();
        for (long value : values)
            buckets.merge(Math.floorDiv(value, interval), 1L, Long::sum);

        List<Object[]> rows = new ArrayList<>();
        rows.add(row("", null, (long) values.size()));
        for (Map.Entry<Long, Long> bucket : buckets.entrySet())
            rows.add(row(facetName, Long.toString(saturatedLowerBound(bucket.getKey(), interval)), bucket.getValue()));
        return rows.toArray(new Object[0][]);
    }

    /**
     * The documented key rendering of long-domain histograms: {@code floorDiv(v, interval) * interval}, saturated
     * at {@code Long.MIN_VALUE} for the single bucket whose true lower bound underflows the long range.
     */
    private static long saturatedLowerBound(long bucketId, long interval)
    {
        try
        {
            return Math.multiplyExact(bucketId, interval);
        }
        catch (ArithmeticException e)
        {
            return bucketId < 0 ? Long.MIN_VALUE : Long.MAX_VALUE;
        }
    }

    /** Ground truth for a count-only range facet: root row + non-empty buckets in bound order. */
    private static Object[][] expectedRange(String facetName, List<Long> values, long... bounds)
    {
        long[] counts = new long[bounds.length];
        for (long value : values)
        {
            int bucket = -1;
            for (int i = 0; i < bounds.length && value >= bounds[i]; i++)
                bucket = i;
            if (bucket >= 0)
                counts[bucket]++;
        }

        List<Object[]> rows = new ArrayList<>();
        rows.add(row("", null, (long) values.size())); // the scan total includes below-first-bound values
        for (int i = 0; i < bounds.length; i++)
        {
            if (counts[i] > 0)
                rows.add(row(facetName, Long.toString(bounds[i]), counts[i]));
        }
        return rows.toArray(new Object[0][]);
    }

    private void insertPrice(List<Long> prices, int pk, long price)
    {
        execute("INSERT INTO %s (pk, ck, price) VALUES (?, 0, ?)", pk, (int) price);
        prices.add(price);
    }

    private static final String PRICE_HISTOGRAM_QUERY =
        "SELECT count(*) FROM %s FACET price_h AS histogram(price, 100) AGGREGATE (count(*))";

    @Test
    public void testHistogramThroughWriteLifecycle()
    {
        createTableAndIndexes();
        List<Long> prices = new ArrayList<>();
        int pk = 0;

        // Memtable only, with negatives (floor semantics: -250 -> bucket -300, -1 -> bucket -100) and exact
        // boundary values (0, 100 -> their own lower bound; 99 shares the 0 bucket)
        for (long price : new long[]{ -250, -100, -1, 0, 99, 100, 250, 250 })
            insertPrice(prices, pk++, price);
        assertRows(execute(PRICE_HISTOGRAM_QUERY), expectedHistogram("price_h", prices, 100));

        // Flushed to a single sstable (kd-tree fast path: whole-segment bucket counting)
        flush();
        assertRows(execute(PRICE_HISTOGRAM_QUERY), expectedHistogram("price_h", prices, 100));

        // Mixed memtable + sstable with overlapping buckets; a null price contributes nowhere (no index entry)
        for (long price : new long[]{ -250, 0, 570 })
            insertPrice(prices, pk++, price);
        execute("INSERT INTO %s (pk, ck, brand) VALUES (?, 0, 'nullprice')", pk++);
        assertRows(execute(PRICE_HISTOGRAM_QUERY), expectedHistogram("price_h", prices, 100));

        // Multiple sstables
        flush();
        for (long price : new long[]{ 99, 100, -99999 })
            insertPrice(prices, pk++, price);
        flush();
        assertRows(execute(PRICE_HISTOGRAM_QUERY), expectedHistogram("price_h", prices, 100));

        // Mixed memtable + multiple sstables, then compacted to one
        insertPrice(prices, pk++, 42);
        assertRows(execute(PRICE_HISTOGRAM_QUERY), expectedHistogram("price_h", prices, 100));
        flush();
        compact();
        assertRows(execute(PRICE_HISTOGRAM_QUERY), expectedHistogram("price_h", prices, 100));
    }

    @Test
    public void testHistogramMultiSegment()
    {
        // Several kd-tree segments per sstable: every segment runs its own bucket-count traversal and the
        // per-segment counts merge by bucket id
        long previous = SegmentBuilder.updateLastValidSegmentRowId(7);
        try
        {
            createTableAndIndexes();
            List<Long> prices = new ArrayList<>();
            for (int i = 0; i < 50; i++)
                insertPrice(prices, i, (i * 37) % 500 - 200);
            flush();
            assertRows(execute(PRICE_HISTOGRAM_QUERY), expectedHistogram("price_h", prices, 100));
        }
        finally
        {
            SegmentBuilder.updateLastValidSegmentRowId(previous);
        }
    }

    @Test
    public void testHistogramBigintAndExtremes()
    {
        createTableAndIndexes();
        List<Long> amounts = new ArrayList<>();
        int pk = 0;
        for (long amount : new long[]{ Long.MIN_VALUE, -1_000_000_000_000_000L, -7, 0, 7, 999,
                                       1_000_000_000_000_000L, 3_000_000_000_000_000L, Long.MAX_VALUE })
        {
            execute("INSERT INTO %s (pk, ck, amount) VALUES (?, 0, ?)", pk++, amount);
            amounts.add(amount);
        }
        // The interval must keep the worst-case bucket span of the full long range within max_buckets (the
        // documented conservative span pre-validation): 1e15 spans ~18k buckets over [Long.MIN, Long.MAX].
        // The Long.MIN_VALUE bucket exercises the saturated lower-bound rendering.
        long interval = 1_000_000_000_000_000L;
        String query = "SELECT count(*) FROM %s FACET amount_h AS histogram(amount, " + interval + ") AGGREGATE (count(*))";
        assertRows(execute(query), expectedHistogram("amount_h", amounts, interval));
        flush();
        assertRows(execute(query), expectedHistogram("amount_h", amounts, interval));
    }

    @Test
    public void testHistogramDouble()
    {
        createTableAndIndexes();
        List<Double> scores = new ArrayList<>();
        int pk = 0;
        for (double score : new double[]{ -5.0, -2.5, -0.1, 0.0, 2.4, 2.5, 7.6, 7.6, 100.25 })
        {
            execute("INSERT INTO %s (pk, ck, score) VALUES (?, 0, ?)", pk++, score);
            scores.add(score);
        }

        // Ground truth with the pinned OpenSearch formula: floor(v / interval) * interval, negatives floor down
        // (-0.1 with interval 2.5 -> bucket -2.5)
        TreeMap<Double, Long> buckets = new TreeMap<>();
        for (double score : scores)
            buckets.merge(Math.floor(score / 2.5) * 2.5, 1L, Long::sum);
        List<Object[]> expected = new ArrayList<>();
        expected.add(row("", null, (long) scores.size()));
        for (Map.Entry<Double, Long> bucket : buckets.entrySet())
            expected.add(row("score_h", Double.toString(bucket.getKey()), bucket.getValue()));

        String query = "SELECT count(*) FROM %s FACET score_h AS histogram(score, 2.5) AGGREGATE (count(*))";
        assertRows(execute(query), expected.toArray(new Object[0][]));
        flush();
        assertRows(execute(query), expected.toArray(new Object[0][]));
    }

    /**
     * Float coverage (review round 2, m23): the 4-byte decode/monotonicity branches
     * (NumericFacetFunction width == 4, float sortable-bits transform, float -> double widening across the
     * scan/conflict paths) had no end-to-end coverage — a regression confined to the width-4 branches would
     * have shipped green. Mirrors the double histogram/range/non-finite assertions on a float column.
     */
    @Test
    public void testHistogramAndRangeFloat()
    {
        createTable("CREATE TABLE %s (pk int, ck int, rating float, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(rating) USING 'StorageAttachedIndex'");
        disableCompaction();

        int pk = 0;
        List<Double> ratings = new ArrayList<>();
        for (float rating : new float[]{ -5.0f, -2.5f, -0.1f, 0.0f, 2.4f, 2.5f, 7.6f, 7.6f, 100.25f })
        {
            execute("INSERT INTO %s (pk, ck, rating) VALUES (?, 0, ?)", pk++, rating);
            ratings.add((double) rating);
        }
        TreeMap<Double, Long> buckets = new TreeMap<>();
        for (double rating : ratings)
            buckets.merge(Math.floor(rating / 2.5) * 2.5, 1L, Long::sum);
        List<Object[]> expected = new ArrayList<>();
        expected.add(row("", null, (long) ratings.size()));
        for (Map.Entry<Double, Long> bucket : buckets.entrySet())
            expected.add(row("rating_h", Double.toString(bucket.getKey()), bucket.getValue()));

        String query = "SELECT count(*) FROM %s FACET rating_h AS histogram(rating, 2.5) AGGREGATE (count(*))";
        assertRows(execute(query), expected.toArray(new Object[0][]));
        flush();
        assertRows(execute(query), expected.toArray(new Object[0][]));

        // range facet and non-finite floats through the same width-4 branches
        execute("INSERT INTO %s (pk, ck, rating) VALUES (?, 0, NaN)", pk++);
        execute("INSERT INTO %s (pk, ck, rating) VALUES (?, 0, Infinity)", pk++);
        execute("INSERT INTO %s (pk, ck, rating) VALUES (?, 0, -Infinity)", pk++);
        Object[][] expectedRange = { row("", null, 12L),
                                     row("r", "0.0", 2L),   // [0.0, 2.5): 0.0, 2.4
                                     row("r", "2.5", 6L) }; // [2.5, inf): 2.5, 7.6, 7.6, 100.25, Infinity, NaN
        String range = "SELECT count(*) FROM %s FACET r AS range(rating, 0.0, 2.5) AGGREGATE (count(*))";
        assertRows(execute(range), expectedRange);   // memtable + sstable mix
        flush();
        assertRows(execute(range), expectedRange);   // kd-tree path
    }

    @Test
    public void testHistogramAndRangeWithNonFiniteDoubles()
    {
        // Regression test: NaN/±Infinity values become the source's min/max term, and the histogram span
        // pre-check used to see a non-finite/NaN span and fail EVERY histogram over the source with a misleading
        // max_buckets error. Non-finite endpoints now make the pre-check inconclusive (accumulation still enforces
        // the budget exactly), and the non-finite values land in their own extreme buckets as documented.
        createTableAndIndexes();
        execute("INSERT INTO %s (pk, ck, score) VALUES (0, 0, NaN)");
        execute("INSERT INTO %s (pk, ck, score) VALUES (1, 0, Infinity)");
        execute("INSERT INTO %s (pk, ck, score) VALUES (2, 0, -Infinity)");
        execute("INSERT INTO %s (pk, ck, score) VALUES (3, 0, 1.0)");
        execute("INSERT INTO %s (pk, ck, score) VALUES (4, 0, 3.0)");
        execute("INSERT INTO %s (pk, ck, score) VALUES (5, 0, Infinity)");

        // Extreme buckets in ascending sortable order: -Infinity < finite lower bounds < +Infinity < NaN
        String histogram = "SELECT count(*) FROM %s FACET h AS histogram(score, 2.5) AGGREGATE (count(*))";
        Object[][] expectedHistogram = { row("", null, 6L),
                                         row("h", "-Infinity", 1L),
                                         row("h", "0.0", 1L),
                                         row("h", "2.5", 1L),
                                         row("h", "Infinity", 2L),
                                         row("h", "NaN", 1L) };
        assertRows(execute(histogram), expectedHistogram);      // memtable
        flush();
        assertRows(execute(histogram), expectedHistogram);      // kd-tree fast path

        // Range facets over the same data are unaffected: -Infinity is below b0 (no bucket, in the total),
        // 3.0/Infinity/NaN all fall in the unbounded last bucket
        Object[][] expectedRange = { row("", null, 6L),
                                     row("r", "0.0", 1L),
                                     row("r", "2.5", 4L) };
        assertRows(execute("SELECT count(*) FROM %s FACET r AS range(score, 0.0, 2.5) AGGREGATE (count(*))"),
                   expectedRange);

        // The skipped pre-check does not lose safety: the exact per-bucket enforcement during accumulation still
        // bounds the scan (5 non-empty buckets over an explicit budget of 3)
        assertThatThrownBy(() -> execute(histogram + " WITH aggregation_options = {'max_buckets':'3'}"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("max_buckets");
    }

    @Test
    public void testHistogramTimestamp()
    {
        createTableAndIndexes();
        long day = 24L * 3600 * 1000;
        List<Long> timestamps = new ArrayList<>();
        int pk = 0;
        // Timestamps around the epoch, including a pre-epoch one (floors to a negative day bucket)
        for (long ts : new long[]{ -day / 2, 0, day / 2, day, day + 1, 3 * day + 12345, 3 * day + 54321 })
        {
            execute("INSERT INTO %s (pk, ck, ts) VALUES (?, 0, ?)", pk++, new Date(ts));
            timestamps.add(ts);
        }
        // Interval = 1 day in millis; bucket keys render as epoch millis
        String query = "SELECT count(*) FROM %s FACET daily AS histogram(ts, " + day + ") AGGREGATE (count(*))";
        assertRows(execute(query), expectedHistogram("daily", timestamps, day));
        flush();
        assertRows(execute(query), expectedHistogram("daily", timestamps, day));
    }

    @Test
    public void testRangeFacet()
    {
        createTableAndIndexes();
        List<Long> prices = new ArrayList<>();
        int pk = 0;
        // -5 is below the first bound (no bucket, still in the root total); 0/10/1000 sit exactly on bounds and
        // belong to the bucket they open; nothing lands in [100, 1000) -> that bucket is omitted; 5000 falls in
        // the unbounded last bucket [1000, +inf)
        for (long price : new long[]{ -5, 0, 3, 9, 10, 11, 99, 1000, 5000 })
            insertPrice(prices, pk++, price);

        String query = "SELECT count(*) FROM %s FACET tiers AS range(price, 0, 10, 100, 1000) AGGREGATE (count(*))";
        assertRows(execute(query), expectedRange("tiers", prices, 0, 10, 100, 1000));
        flush();
        assertRows(execute(query), expectedRange("tiers", prices, 0, 10, 100, 1000));

        // Negative bounds work too (grammar accepts negative literals)
        assertRows(execute("SELECT count(*) FROM %s FACET tiers AS range(price, -10, 0, 10) AGGREGATE (count(*))"),
                   expectedRange("tiers", prices, -10, 0, 10));

        // Decimal bounds on a double column
        execute("INSERT INTO %s (pk, ck, score) VALUES (?, 0, ?)", pk++, 0.5);
        execute("INSERT INTO %s (pk, ck, score) VALUES (?, 0, ?)", pk++, 2.5);
        execute("INSERT INTO %s (pk, ck, score) VALUES (?, 0, ?)", pk, -1.25);
        assertRows(execute("SELECT count(*) FROM %s FACET s AS range(score, -1.5, 0.5, 2.5) AGGREGATE (count(*))"),
                   row("", null, 3L),
                   row("s", "-1.5", 1L),
                   row("s", "0.5", 1L),
                   row("s", "2.5", 1L));
    }

    @Test
    public void testHistogramLargeSingleSegmentFastPath()
    {
        // The whole-tree bucket-counting fast path (BKDReader#countBuckets, the OpenSearch "filter rewrite") over
        // a kd-tree with INTERNAL nodes: more than BKDWriter.DEFAULT_MAX_POINTS_IN_LEAF_NODE (1024) points in one
        // segment forces multiple leaves, exercising the split-dim save/restore of the internal-node recursion and
        // the multi-leaf leafCounts subtree summation that single-leaf trees never reach.
        createTableAndIndexes();
        int points = 3 * BKDWriter.DEFAULT_MAX_POINTS_IN_LEAF_NODE - 72; // 3000: ~4 leaves of ~750 points
        List<Long> prices = new ArrayList<>();
        int pk = 0;
        // Deterministic spread over [-1249, 1249] with duplicates (i and i + 1250 collide) and both signs
        for (int i = 0; i < points; i++)
            insertPrice(prices, pk++, ((i % 2 == 0) ? 1 : -1) * ((i * 7) % 1250));
        flush(); // one sstable, one segment (well under the segment row id limit)

        // Interval 5: hundreds of buckets, bucket boundaries falling inside leaves (boundary-crossing leaves read
        // their packed values). Interval 100: boundaries inside leaves and between subtrees. Interval 1000: a
        // bucket spanning ~750+ consecutive points — whole subtrees fully contained in one bucket, counted from
        // their leaf headers alone.
        for (long interval : new long[]{ 5, 100, 1000 })
        {
            assertRows(execute("SELECT count(*) FROM %s FACET h AS histogram(price, " + interval + ") AGGREGATE (count(*))"),
                       expectedHistogram("h", prices, interval));
        }

        // Range bounds falling inside leaves and between subtrees, with a wide fully-contained middle bucket and
        // values below the first bound
        assertRows(execute("SELECT count(*) FROM %s FACET r AS range(price, -1200, -400, 0, 3, 700, 1249) AGGREGATE (count(*))"),
                   expectedRange("r", prices, -1200, -400, 0, 3, 700, 1249));
    }

    @Test
    public void testConflictOverflowShortCircuitsNumericScan()
    {
        // Mirrors AggregationPushdownExactTest#testConflictOverflowShortCircuitsScan for the numeric facet path:
        // once the conflict sink overflows max_conflict_rows the whole result is discarded for the overflow
        // marker, so the scan must stop offering keys instead of resolving every remaining posting
        createTableAndIndexes();
        int rows = 400;
        for (int i = 0; i < rows; i++)
            execute("INSERT INTO %s (pk, ck, price) VALUES (?, 0, ?)", i, 100);
        flush();
        // Overwrite every row into another bucket: all 2 * rows postings of the two sources are possibly stale
        for (int i = 0; i < rows; i++)
            execute("INSERT INTO %s (pk, ck, price) VALUES (?, 0, ?)", i, 900);

        long offeredBefore = GroupScanExecutor.conflictKeysOffered();
        assertThatThrownBy(() -> execute(PRICE_HISTOGRAM_QUERY +
                                         " WITH aggregation_options = {'staleness':'exact', 'max_conflict_rows':'5'}"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("max_conflict_rows = 5");
        long offered = GroupScanExecutor.conflictKeysOffered() - offeredBefore;
        // The sink overflows at limit + 1 = 6 offered keys; the scan must bail out right there rather than offer
        // all 800 possibly-stale postings (small slack for per-source loop granularity)
        assertThat(offered).isGreaterThan(5L);
        assertThat(offered).isLessThanOrEqualTo(20L);
    }

    @Test
    public void testTokenRangeRestriction()
    {
        // A token-restricted facet exercises the slow path: per-point rowId -> primary key resolution
        createTableAndIndexes();
        for (int i = 0; i < 60; i++)
            execute("INSERT INTO %s (pk, ck, price) VALUES (?, 0, ?)", i, (i * 13) % 400 - 100);
        flush();

        TreeMap<Long, Long> buckets = new TreeMap<>();
        long total = 0;
        for (UntypedResultSet.Row row : execute("SELECT price FROM %s WHERE token(pk) > token(29)"))
        {
            buckets.merge(Math.floorDiv(row.getInt("price"), 100L), 1L, Long::sum);
            total++;
        }
        List<Object[]> expected = new ArrayList<>();
        expected.add(row("", null, total));
        for (Map.Entry<Long, Long> bucket : buckets.entrySet())
            expected.add(row("price_h", Long.toString(bucket.getKey() * 100), bucket.getValue()));

        assertRows(execute("SELECT count(*) FROM %s WHERE token(pk) > token(29) " +
                           "FACET price_h AS histogram(price, 100) AGGREGATE (count(*))"),
                   expected.toArray(new Object[0][]));
    }

    @Test
    public void testExactStalenessUnderOverwrites()
    {
        createTableAndIndexes();
        execute("INSERT INTO %s (pk, ck, price) VALUES (1, 1, 50)");   // bucket 0
        execute("INSERT INTO %s (pk, ck, price) VALUES (2, 1, 150)");  // bucket 100
        execute("INSERT INTO %s (pk, ck, price) VALUES (3, 1, 250)");  // bucket 200
        flush();

        // Move pk=1 from bucket 0 to bucket 300: the flushed kd-tree still lists pk=1 under 50
        execute("INSERT INTO %s (pk, ck, price) VALUES (1, 1, 350)");
        // ... and delete pk=2 (bucket 100) entirely, flushing the tombstone next to the stale point
        execute("DELETE FROM %s WHERE pk = 2 AND ck = 1");
        flush();

        // staleness 'exact' (the default) resolves the conflicted keys through the reconciling read path and
        // re-buckets them from their live values: buckets 200 and 300 with one row each
        Object[][] expected = { row("", null, 2L), row("price_h", "200", 1L), row("price_h", "300", 1L) };
        assertRows(execute(PRICE_HISTOGRAM_QUERY), expected);
        assertRows(execute(PRICE_HISTOGRAM_QUERY + " WITH aggregation_options = {'staleness':'exact'}"), expected);

        // 'assume_immutable' trusts the points: the stale bucket-0 point of the overwritten pk=1 and the deleted
        // pk=2's bucket-100 point over-count (documented assertion behavior), and the tripwire warns
        ClientWarn.instance.captureWarnings();
        assertRows(execute(PRICE_HISTOGRAM_QUERY + " WITH aggregation_options = {'staleness':'assume_immutable'}"),
                   row("", null, 4L),
                   row("price_h", "0", 1L),
                   row("price_h", "100", 1L),
                   row("price_h", "200", 1L),
                   row("price_h", "300", 1L));
        List<String> warnings = ClientWarn.instance.getWarnings();
        ClientWarn.instance.resetWarnings();
        assertThat(warnings).isNotNull();
        assertThat(warnings).anyMatch(w -> w.contains("over-count"));

        // Compaction reconciles the row versions, making both stalenesses exact again
        compact();
        assertRows(execute(PRICE_HISTOGRAM_QUERY + " WITH aggregation_options = {'staleness':'assume_immutable'}"),
                   expected);
    }

    @Test
    public void testExactStalenessNumericFacetAfterTermsFacet()
    {
        // Regression test: exact-staleness conflict resolution re-reads the real bucket column of NUMERIC facets
        // from the reconciled rows, so the column must be part of the command's column filter even when the facet
        // is not facet 0 (facet 0's column is always fetched as the internal ordering column, which masked this).
        createTableAndIndexes();
        execute("INSERT INTO %s (pk, ck, price, brand) VALUES (1, 1, 50, 'apple')");   // bucket 0
        execute("INSERT INTO %s (pk, ck, price, brand) VALUES (2, 1, 150, 'banana')"); // bucket 100
        flush();

        // Move pk=1 from bucket 0 to bucket 300 in a second sstable: the first kd-tree still lists pk=1 under 50,
        // so the histogram scan must resolve pk=1 through the reconciling read path and re-bucket it from its
        // live price
        execute("INSERT INTO %s (pk, ck, price, brand) VALUES (1, 1, 350, 'apple')");
        flush();

        String query = "SELECT count(*) FROM %s " +
                       "FACET brands  AS terms(brand, 10) AGGREGATE (count(*)) " +
                       "FACET price_h AS histogram(price, 100) AGGREGATE (count(*)) " +
                       "FACET tiers   AS range(price, 0, 200) AGGREGATE (count(*)) " +
                       "WITH aggregation_options = {'staleness':'exact'}";
        assertRows(execute(query),
                   row("", null, 2L),
                   row("brands", "apple", 1L),
                   row("brands", "banana", 1L),
                   row("price_h", "100", 1L),
                   row("price_h", "300", 1L),
                   row("tiers", "0", 1L),
                   row("tiers", "200", 1L));
    }

    @Test
    public void testCombinedTermsHistogramAndRangeFacets()
    {
        createTableAndIndexes();
        execute("INSERT INTO %s (pk, ck, price, brand) VALUES (1, 1, 50, 'apple')");
        execute("INSERT INTO %s (pk, ck, price, brand) VALUES (2, 1, 150, 'apple')");
        flush();
        execute("INSERT INTO %s (pk, ck, price, brand) VALUES (3, 1, 155, 'banana')");
        execute("INSERT INTO %s (pk, ck, price, brand) VALUES (4, 1, 2000, 'apple')");

        // One statement mixing all three facet functions; the root count(*) comes from the first facet's scan.
        // Result blocks in declaration order: terms ranked by count desc, histogram/range by key asc.
        assertRows(execute("SELECT count(*) FROM %s " +
                           "FACET brands  AS terms(brand, 10) AGGREGATE (count(*)) " +
                           "FACET price_h AS histogram(price, 100) AGGREGATE (count(*)) " +
                           "FACET tiers   AS range(price, 0, 100, 1000) AGGREGATE (count(*)) " +
                           "WITH aggregation_options = {'staleness':'exact'}"),
                   row("", null, 4L),
                   row("brands", "apple", 3L),
                   row("brands", "banana", 1L),
                   row("price_h", "0", 1L),
                   row("price_h", "100", 2L),
                   row("price_h", "2000", 1L),
                   row("tiers", "0", 1L),
                   row("tiers", "100", 2L),
                   row("tiers", "1000", 1L));

        // ... and with a numeric facet first: the root count comes from the histogram scan
        assertRows(execute("SELECT count(*) FROM %s " +
                           "FACET price_h AS histogram(price, 1000) AGGREGATE (count(*)) " +
                           "FACET brands  AS terms(brand, 1) AGGREGATE (count(*))"),
                   row("", null, 4L),
                   row("price_h", "0", 3L),
                   row("price_h", "2000", 1L),
                   row("brands", "apple", 3L));
    }

    @Test
    public void testMaxBucketsBreach()
    {
        createTableAndIndexes();
        execute("INSERT INTO %s (pk, ck, price) VALUES (1, 1, 0)");
        execute("INSERT INTO %s (pk, ck, price) VALUES (2, 1, 100000000)");

        // A tiny interval over a wide data range: the worst-case bucket span (predicted from the index min/max
        // metadata before scanning) breaches the budget and fails cleanly, memtable-only and flushed alike
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET h AS histogram(price, 1) AGGREGATE (count(*))"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("max_buckets");
        flush();
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET h AS histogram(price, 1) AGGREGATE (count(*))"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("max_buckets");

        // An explicit lower budget trips on an otherwise reasonable interval
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET h AS histogram(price, 100) AGGREGATE (count(*))" +
                                         " WITH aggregation_options = {'max_buckets':'10'}"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("max_buckets");

        // Range facets have a statically-known bucket count, validated at preparation time
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET r AS range(price, 0, 1, 2, 3, 4) AGGREGATE (count(*))" +
                                         " WITH aggregation_options = {'max_buckets':'3'}"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("max_buckets = 3");

        // A within-budget histogram on the same data is fine
        assertRows(execute("SELECT count(*) FROM %s FACET h AS histogram(price, 100000000) AGGREGATE (count(*))"),
                   row("", null, 2L),
                   row("h", "0", 1L),
                   row("h", "100000000", 1L));
    }

    @Test
    public void testValidationMatrix()
    {
        createTableAndIndexes();
        execute("INSERT INTO %s (pk, ck, price, brand, tag) VALUES (1, 1, 1, 'a', 1)");

        // Non-numeric column
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET f AS histogram(brand, 100) AGGREGATE (count(*))"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("only supported on int, bigint, timestamp, float and double");

        // Numeric column without a SAI index
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET f AS histogram(tag, 100) AGGREGATE (count(*))"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("numeric SAI index");

        // Primary key column
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET f AS histogram(pk, 100) AGGREGATE (count(*))"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("regular");

        // A literal (non-column) first argument
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET f AS histogram(100, 100) AGGREGATE (count(*))"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("column followed by numeric literals");

        // Bad intervals: zero, negative, non-integer for an integer column, wrong arity
        for (String interval : new String[]{ "0", "-100" })
        {
            assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET f AS histogram(price, " + interval + ") AGGREGATE (count(*))"))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("must be a positive integer");
        }
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET f AS histogram(score, 0.0) AGGREGATE (count(*))"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("must be a positive number");
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET f AS histogram(price, 2.5) AGGREGATE (count(*))"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("must be a positive integer");
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET f AS histogram(price) AGGREGATE (count(*))"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("column followed by numeric literals");
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET f AS histogram(price, 10, 20) AGGREGATE (count(*))"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("exactly two arguments");

        // Bad range bounds: too few, non-monotonic, duplicates
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET f AS range(price, 5) AGGREGATE (count(*))"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("at least two bounds");
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET f AS range(price, 0, 100, 50) AGGREGATE (count(*))"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("strictly increasing");
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET f AS range(price, 0, 0) AGGREGATE (count(*))"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("strictly increasing");

        // Unknown facet function regression (the java-side registry rejects with the full supported list)
        assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET f AS foo(price, 100) AGGREGATE (count(*))"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("Unknown facet function 'foo'")
            .hasMessageContaining("histogram");

        // Numeric facets support only the count metric in this slice
        for (String aggregate : new String[]{ "min(price)", "max(price)", "sum(price)", "count(brand)" })
        {
            assertThatThrownBy(() -> execute("SELECT count(*) FROM %s FACET f AS histogram(price, 100) AGGREGATE (" + aggregate + ")"))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("count");
        }

        // Root min/max over a column that is only numeric-faceted is rejected (numeric scans ship no term bounds)
        assertThatThrownBy(() -> execute("SELECT count(*), min(price) FROM %s FACET f AS histogram(price, 100) AGGREGATE (count(*))"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("root facet");

        // ... but count(price) maps onto the histogram facet's scan total
        assertRows(execute("SELECT count(price) FROM %s FACET f AS histogram(price, 100) AGGREGATE (count(*))"),
                   row("", null, 1L),
                   row("f", "0", 1L));
    }

    @Test
    public void testEmptyTable()
    {
        createTableAndIndexes();
        assertRows(execute(PRICE_HISTOGRAM_QUERY), row("", null, 0L));
        assertRows(execute("SELECT count(*) FROM %s FACET tiers AS range(price, 0, 10) AGGREGATE (count(*))"),
                   row("", null, 0L));
    }
}
