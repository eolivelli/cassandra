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
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.io.IndexFileUtils;
import org.apache.cassandra.index.sai.disk.io.IndexInputReader;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.RandomAccessReader;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * End-to-end tests for the element-ordinal precision layer of {@code CONTAINS ELEMENT} groups
 * (opensearch-catchup W2-N3b, nested-data stage N3.2): at {@code Version.NESTED_EARLIEST} (GA) the
 * {@code values(col).field} indexes interleave a stable per-element ordinal (Murmur hash of the element's cell
 * path) with every posting, and the group's equality sub-predicates are intersected index-side on
 * {@code (rowId, ordinal)} per sstable instead of at row level — shrinking the candidate set the row
 * post-filter has to read, while never changing results (the post-filter stays on unconditionally).
 * <p>
 * The candidates-before-post-filter proof uses the {@code TotalKeysFetched} per-table metric (the number of
 * keys the index handed to the post-filtering read path): on a crafted cross-element dataset the GA per-element
 * intersection must fetch strictly fewer keys than the pre-GA (FA) row-level AND, with identical results.
 * <p>
 * Hash-collision behavior is not fault-injectable (the ordinal is a fixed Murmur-hash of the cell path), but is
 * covered by the design argument tested elsewhere in this class: colliding ordinals could only ADD candidates
 * (false positives), and every query here asserts exact results after the unconditional per-element post-filter,
 * which removes any such candidate.
 */
public class NestedElementOrdinalTest extends SAITester
{
    /** Counter for explicit index names (CQLTester's generated-name prediction doesn't understand path targets). */
    private static int indexCounter = 0;

    @Before
    public void setupJmx() throws Throwable
    {
        // the candidates-before-post-filter proof reads the TotalKeysFetched table metric over JMX
        startJMXServer();
        createMBeanServerConnection();
    }

    @After
    public void resetVersion()
    {
        SAIUtil.resetCurrentVersion();
    }

    private void createPeopleTable()
    {
        String type = createType("CREATE TYPE %s (city text, zip text, age int)");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, people list<frozen<" + type + ">>)");
    }

    private void createPathIndexes(String... targets)
    {
        for (String target : targets)
            createIndex(String.format("CREATE CUSTOM INDEX nested_ord_idx_%d ON %%s(%s) USING 'StorageAttachedIndex'", indexCounter++, target));
    }

    private static String person(String city, String zip, int age)
    {
        return String.format("{city: '%s', zip: '%s', age: %d}", city, zip, age);
    }

    private long totalKeysFetched()
    {
        return ((Number) getMetricValue(objectNameNoIndex("TotalKeysFetched", KEYSPACE, currentTable(),
                                                          TableQueryMetrics.PerTable.METRIC_TYPE))).longValue();
    }

    /**
     * Runs the query and returns (matched keys, keys the index fetched for post-filtering).
     */
    private Object[] queryWithKeysFetched(String query)
    {
        long before = totalKeysFetched();
        UntypedResultSet result = execute(query);
        Set<Integer> keys = new HashSet<>();
        for (UntypedResultSet.Row row : result)
            keys.add(row.getInt("k"));
        long fetched = totalKeysFetched() - before;
        return new Object[]{ keys, fetched };
    }

    /**
     * The observable proof that the precision layer works: a crafted cross-element dataset where every row is a
     * row-level AND candidate for (city='Paris' AND zip='75001') but only one row has a single element matching
     * both. Queried on a pre-GA (FA) index build the index must fetch every row; after a rebuild at GA
     * (nodetool rebuild_index analog: compaction) the per-element (rowId, ordinal) intersection must fetch
     * (nearly) only the true match. Results must be identical in both runs.
     */
    @Test
    public void testPerElementIntersectionShrinksCandidates() throws Throwable
    {
        // Build the index at FA: postings carry no ordinals, CONTAINS ELEMENT degrades to row-level AND
        SAIUtil.setCurrentVersion(Version.FA);
        createPeopleTable();
        createPathIndexes("values(people).city", "values(people).zip");

        int rows = 100;
        for (int i = 1; i <= rows; i++)
        {
            // the cross-element trap: city matches in one element, zip in the other
            execute("INSERT INTO %s (k, people) VALUES (?, [" + person("Paris", "zip" + i, 20)
                    + ", " + person("City" + i, "75001", 30) + "])", i);
        }
        // the single true same-element match
        execute("INSERT INTO %s (k, people) VALUES (?, [" + person("Paris", "75001", 40) + "])", rows + 1);
        flush();

        String query = "SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND zip = '75001')";

        Object[] rowLevel = queryWithKeysFetched(query);
        @SuppressWarnings("unchecked")
        Set<Integer> rowLevelKeys = (Set<Integer>) rowLevel[0];
        long rowLevelFetched = (long) rowLevel[1];
        assertEquals(Set.of(rows + 1), rowLevelKeys);
        // the row-level AND cannot separate cross-element combinations: every row is a candidate
        assertTrue("row-level AND should fetch all " + (rows + 1) + " rows, fetched " + rowLevelFetched,
                   rowLevelFetched >= rows + 1);

        // Rebuild at GA (what `nodetool rebuild_index` does for upgrades): postings become ordinal-bearing
        SAIUtil.setCurrentVersion(Version.NESTED_EARLIEST);
        compact();

        Object[] perElement = queryWithKeysFetched(query);
        @SuppressWarnings("unchecked")
        Set<Integer> perElementKeys = (Set<Integer>) perElement[0];
        long perElementFetched = (long) perElement[1];
        assertEquals(Set.of(rows + 1), perElementKeys);
        // the (rowId, ordinal) intersection sees through the cross-element trap: only the true match is fetched
        assertEquals("per-element intersection should fetch only the true match", 1, perElementFetched);
        assertTrue(perElementFetched < rowLevelFetched);
    }

    /**
     * Mixed pre-GA/GA segments in one query: the FA-built sstable falls back to per-sstable row-level AND, the
     * GA-built sstable uses the per-element intersection, and their union post-filters to exact results.
     */
    @Test
    public void testMixedVersionSSTablesFallback() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.FA);
        createPeopleTable();
        createPathIndexes("values(people).city", "values(people).zip");

        // sstable 1 at FA: a true match and a cross-element trap
        execute("INSERT INTO %s (k, people) VALUES (1, [" + person("Paris", "75001", 30) + "])");
        execute("INSERT INTO %s (k, people) VALUES (2, [" + person("Paris", "11111", 25) + ", " + person("Lyon", "75001", 40) + "])");
        flush();

        // sstable 2 at GA: another true match and another trap
        SAIUtil.setCurrentVersion(Version.NESTED_EARLIEST);
        execute("INSERT INTO %s (k, people) VALUES (3, [" + person("Paris", "75001", 50) + "])");
        execute("INSERT INTO %s (k, people) VALUES (4, [" + person("Paris", "22222", 35) + ", " + person("Nice", "75001", 45) + "])");
        flush();

        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND zip = '75001')"),
                                row(1), row(3));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Lyon' AND zip = '75001')"),
                                row(2));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Nice' AND zip = '75001')"),
                                row(4));

        // compaction rebuilds everything at GA; results unchanged
        compact();
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND zip = '75001')"),
                                row(1), row(3));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Lyon' AND zip = '75001')"),
                                row(2));
    }

    /**
     * Element overwrites across sstables: overwriting a list element by position keeps its cell path, so the new
     * cell gets the SAME ordinal in the new sstable (the intersection finds the updated element there), while
     * the stale old-sstable postings can only produce false-positive candidates that the per-element post-filter
     * removes against the merged row.
     */
    @Test
    public void testElementOverwriteAcrossSSTables() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.NESTED_EARLIEST);
        createPeopleTable();
        createPathIndexes("values(people).city", "values(people).zip");

        execute("INSERT INTO %s (k, people) VALUES (1, [" + person("Paris", "75001", 30) + ", " + person("Lyon", "69000", 40) + "])");
        execute("INSERT INTO %s (k, people) VALUES (2, [" + person("Paris", "75001", 20) + "])");
        flush();

        // overwrite element 0 of k=1 in a second sstable: same cell path -> same ordinal, new zip
        execute("UPDATE %s SET people[0] = " + person("Paris", "75002", 30) + " WHERE k = 1");
        flush();

        // the updated element matches in the NEW sstable (same-cell intersection); k=2 still matches on the old one
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND zip = '75002')"),
                                row(1));
        // the OLD element version is a stale candidate in the first sstable: the post-filter must reject k=1
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND zip = '75001')"),
                                row(2));
        // untouched element of k=1 still matches
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Lyon' AND zip = '69000')"),
                                row(1));

        compact();
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND zip = '75002')"),
                                row(1));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND zip = '75001')"),
                                row(2));
    }

    /**
     * Same-element semantics matrix at GA across the memtable/flushed/compacted storage states — the ordinal
     * intersection must not change any result of the N3a semantics (memtable stays row-level by design; the
     * post-filter makes all three states agree).
     */
    @Test
    public void testSameElementMatrixAcrossStorageStates() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.NESTED_EARLIEST);
        createPeopleTable();
        createPathIndexes("values(people).city", "values(people).zip", "values(people).age");

        execute("INSERT INTO %s (k, people) VALUES (1, [" + person("Paris", "75001", 30) + "])");
        execute("INSERT INTO %s (k, people) VALUES (2, [" + person("Paris", "11111", 25) + ", " + person("Lyon", "75001", 40) + "])");
        execute("INSERT INTO %s (k, people) VALUES (3, [" + person("Paris", "75002", 35) + ", " + person("London", "SW1A", 20) + "])");
        execute("INSERT INTO %s (k, people) VALUES (4, [])");
        execute("INSERT INTO %s (k, people) VALUES (5, null)");

        for (int state = 0; state < 3; state++)
        {
            String stage = "state " + state;
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND zip = '75001')"),
                                    row(1));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND zip = '11111')"),
                                    row(2));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Lyon' AND zip = '75001')"),
                                    row(2));
            // cross-element combination must not match
            assertEquals(stage, 0, execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Lyon' AND zip = '11111')").size());
            // group mixing per-element (city, zip) intersection with a row-level range sub-predicate (age)
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND zip = '75002' AND age >= 30)"),
                                    row(3));
            assertEquals(stage, 0, execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND zip = '75002' AND age < 30)").size());
            // two groups stay independent conjuncts
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris') " +
                                            "AND people CONTAINS ELEMENT (zip = '75001')"),
                                    row(1), row(2));

            if (state == 0)
                flush();
            else if (state == 1)
                compact();
        }
    }

    /**
     * Multi-sstable rows: elements of the same row spread over several sstables. An element added in a later
     * sstable matches via that sstable's own per-element intersection; combinations whose sub-terms only co-occur
     * across different sstables (never in one element) must not match.
     */
    @Test
    public void testRowSpreadAcrossSSTables() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.NESTED_EARLIEST);
        createPeopleTable();
        createPathIndexes("values(people).city", "values(people).zip");

        execute("INSERT INTO %s (k, people) VALUES (1, [" + person("Paris", "11111", 30) + "])");
        flush();
        // append an element to the same row in a second sstable
        execute("UPDATE %s SET people = people + [" + person("Lyon", "75001", 40) + "] WHERE k = 1");
        flush();

        // each element matches in the sstable that holds it
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND zip = '11111')"),
                                row(1));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Lyon' AND zip = '75001')"),
                                row(1));
        // cross-element (and cross-sstable) combinations must not
        assertEquals(0, execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND zip = '75001')").size());
        assertEquals(0, execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Lyon' AND zip = '11111')").size());

        compact();
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Lyon' AND zip = '75001')"),
                                row(1));
        assertEquals(0, execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND zip = '75001')").size());
    }

    /**
     * Element removals and whole-collection replacement: removed/replaced elements leave stale ordinal-bearing
     * postings behind, which must surface only as post-filtered-away candidates.
     */
    @Test
    public void testElementRemovalAndCollectionReplacement() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.NESTED_EARLIEST);
        createPeopleTable();
        createPathIndexes("values(people).city", "values(people).zip");

        execute("INSERT INTO %s (k, people) VALUES (1, [" + person("Paris", "75001", 30) + ", " + person("Lyon", "69000", 40) + "])");
        execute("INSERT INTO %s (k, people) VALUES (2, [" + person("Paris", "75001", 20) + "])");
        flush();

        // remove the matching element of k=1
        execute("DELETE people[0] FROM %s WHERE k = 1");
        // replace the whole collection of k=2
        execute("INSERT INTO %s (k, people) VALUES (2, [" + person("Berlin", "10115", 50) + "])");

        for (int state = 0; state < 3; state++)
        {
            assertEquals("state " + state, 0,
                         execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND zip = '75001')").size());
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Lyon' AND zip = '69000')"),
                                    row(1));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Berlin' AND zip = '10115')"),
                                    row(2));
            if (state == 0)
                flush();
            else if (state == 1)
                compact();
        }
    }

    /**
     * Randomized ground-truth comparison across storage states: random small collections queried with random
     * same-element pairs; the index-backed execution (per-element intersection at GA) must agree with
     * client-side evaluation of the same-element semantics.
     */
    @Test
    public void testRandomizedGroundTruth() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.NESTED_EARLIEST);
        createPeopleTable();
        createPathIndexes("values(people).city", "values(people).zip");

        long seed = System.nanoTime();
        Random random = new Random(seed);
        String[] cities = { "Paris", "Lyon", "Nice", "Lille" };
        String[] zips = { "A", "B", "C", "D" };

        int rows = 60;
        List<List<String[]>> data = new ArrayList<>(); // per row: list of [city, zip]
        for (int k = 0; k < rows; k++)
        {
            int elements = random.nextInt(4); // 0..3
            List<String[]> rowElements = new ArrayList<>();
            List<String> literals = new ArrayList<>();
            for (int e = 0; e < elements; e++)
            {
                String city = cities[random.nextInt(cities.length)];
                String zip = zips[random.nextInt(zips.length)];
                rowElements.add(new String[]{ city, zip });
                literals.add(person(city, zip, e));
            }
            data.add(rowElements);
            execute("INSERT INTO %s (k, people) VALUES (?, [" + String.join(", ", literals) + "])", k);
        }

        for (int state = 0; state < 3; state++)
        {
            for (String city : cities)
            {
                for (String zip : zips)
                {
                    Set<Integer> expected = new HashSet<>();
                    for (int k = 0; k < rows; k++)
                        for (String[] element : data.get(k))
                            if (element[0].equals(city) && element[1].equals(zip))
                                expected.add(k);

                    UntypedResultSet result = execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = '"
                                                      + city + "' AND zip = '" + zip + "')");
                    Set<Integer> actual = new HashSet<>();
                    for (UntypedResultSet.Row row : result)
                        actual.add(row.getInt("k"));
                    assertEquals("seed=" + seed + " state=" + state + " city=" + city + " zip=" + zip, expected, actual);
                }
            }
            if (state == 0)
                flush();
            else if (state == 1)
                compact();
        }
    }

    /**
     * A failure in the middle of the per-element assembly (an I/O error or an
     * {@link org.apache.cassandra.index.sai.utils.AbortedOperationException} from a timeout checkpoint while
     * opening a later segment's postings) must not leak the postings already opened — in particular the
     * in-progress per-segment list of the failing sub-predicate, which is not yet owned by any closeable
     * container. The sstable is compacted into multiple small segments so that failures land mid-segment-loop
     * with earlier segments' postings already open. Every input opened during the failed query — whatever the
     * failure point — must be closed by the time the query unwinds (injection through the {@link IndexFileUtils}
     * override seam, mirroring {@code AggregationPushdownTest#testSegmentIteratorConstructionFailureDoesNotLeak}).
     */
    @Test
    public void testMidAssemblyFailureDoesNotLeakInputs() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.NESTED_EARLIEST);
        createPeopleTable();
        createPathIndexes("values(people).city", "values(people).zip");

        for (int i = 1; i <= 16; i++)
            execute("INSERT INTO %s (k, people) VALUES (?, [" + person("Paris", "zip" + i, 20)
                    + ", " + person("City" + i, "75001", 30) + "])", i);
        execute("INSERT INTO %s (k, people) VALUES (17, [" + person("Paris", "75001", 40) + "])");
        flush();

        // rebuild into many small segments, so every segment carries both terms and the per-sub segment loop
        // has in-progress postings when a later segment's open fails
        long previous = SegmentBuilder.updateLastValidSegmentRowId(3);
        try
        {
            compact();
        }
        finally
        {
            SegmentBuilder.updateLastValidSegmentRowId(previous);
        }

        assertInjectedFailuresNeverLeakInputs("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND zip = '75001')",
                                              new Object[][]{ new Object[]{ 17 } });
    }

    /**
     * Same leak proof for the per-sstable row-level fallback ({@code QueryController#closeAndFallBackToRowLevel}):
     * on a pre-GA (FA) sstable the ordinal probe opens nothing and the fallback intersects the plain per-sstable
     * searches — a failure while searching a later sub-predicate must close the iterators the earlier
     * sub-predicates already handed to the intersection builder.
     */
    @Test
    public void testFallbackMidSearchFailureDoesNotLeakInputs() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.FA);
        createPeopleTable();
        createPathIndexes("values(people).city", "values(people).zip");

        execute("INSERT INTO %s (k, people) VALUES (1, [" + person("Paris", "75001", 30) + "])");
        execute("INSERT INTO %s (k, people) VALUES (2, [" + person("Paris", "11111", 25) + ", " + person("Lyon", "75001", 40) + "])");
        flush();

        // queries run at GA but the sstable index build predates ordinals: per-sstable row-level fallback
        SAIUtil.setCurrentVersion(Version.NESTED_EARLIEST);

        assertInjectedFailuresNeverLeakInputs("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND zip = '75001')",
                                              new Object[][]{ new Object[]{ 1 } });
    }

    /**
     * Runs the query once under close-tracking to count the inputs it opens (all of which must be closed when
     * the query completes), then re-runs it once per open with an injected failure at exactly that open,
     * asserting the query fails and every input opened before the failure is closed on the way out.
     */
    private void assertInjectedFailuresNeverLeakInputs(String query, Object[][] expectedRows) throws Throwable
    {
        TrackingIndexFileUtils tracking = new TrackingIndexFileUtils(Integer.MAX_VALUE);
        IndexFileUtils.setOverrideInstance(tracking);
        try
        {
            assertRowsIgnoringOrder(execute(query), expectedRows);
        }
        finally
        {
            IndexFileUtils.setOverrideInstance(null);
        }
        int totalOpens = tracking.closedFlags.size();
        assertTrue("expected the nested query to open several inputs, opened " + totalOpens, totalOpens >= 4);
        assertAllTrackedInputsClosed("clean run", tracking);

        for (int n = 1; n <= totalOpens; n++)
        {
            tracking = new TrackingIndexFileUtils(n);
            IndexFileUtils.setOverrideInstance(tracking);
            Throwable failure = null;
            try
            {
                execute(query);
            }
            catch (Throwable t)
            {
                failure = t;
            }
            finally
            {
                IndexFileUtils.setOverrideInstance(null);
            }
            assertNotNull("the query should fail when open " + n + " of " + totalOpens + " fails", failure);
            assertAllTrackedInputsClosed("failing open " + n + " of " + totalOpens, tracking);
        }
    }

    private static void assertAllTrackedInputsClosed(String stage, TrackingIndexFileUtils tracking)
    {
        for (int i = 0; i < tracking.closedFlags.size(); i++)
            assertTrue(stage + ": input " + (i + 1) + " of " + tracking.closedFlags.size() + " was leaked",
                       tracking.closedFlags.get(i).get());
    }

    /**
     * An {@link IndexFileUtils} override that tracks the close state of every input it opens and fails the n-th
     * open, to exercise the partial-assembly cleanup of the nested per-element iterator
     * (same seam as {@code AggregationPushdownTest.TrackingIndexFileUtils}).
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
        public synchronized IndexInputReader openInput(FileHandle handle)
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
