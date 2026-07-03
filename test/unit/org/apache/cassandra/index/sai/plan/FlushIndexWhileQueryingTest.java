/*
 * Copyright DataStax, Inc.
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

package org.apache.cassandra.index.sai.plan;

import java.util.List;
import java.util.Set;
import java.util.concurrent.ForkJoinPool;

import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.io.util.File;

import org.junit.Test;
import org.mockito.Mockito;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Test to cover edge cases related to memtable flush during query execution.
 */
public class FlushIndexWhileQueryingTest extends SAITester
{
    @Test
    public void testFlushAfterQueryViewBuildEqualityQuery() throws Throwable
    {
        createTable("CREATE TABLE %s (k text PRIMARY KEY, x int)");

        createIndex("CREATE CUSTOM INDEX ON %s(x) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (k, x) VALUES (?, ?)", "a", 0);
        execute("INSERT INTO %s (k, x) VALUES (?, ?)", "b", 0);
        execute("INSERT INTO %s (k, x) VALUES (?, ?)", "c", 1);

        testFlushAfterQueryViewBuiltBeforeQueryExecution("SELECT k FROM %s WHERE x = 0", 2);
    }

    @Test
    public void testFlushAfterQueryViewBuildNotContainsQuery() throws Throwable
    {
        createTable("CREATE TABLE %s (k text PRIMARY KEY, x set<int>)");

        createIndex("CREATE CUSTOM INDEX ON %s(x) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (k, x) VALUES ('a', {1, 2, 3})");
        execute("INSERT INTO %s (k, x) VALUES ('b', {1, 2, 3})");
        execute("INSERT INTO %s (k, x) VALUES ('c', {1, 2, 4})");

        testFlushAfterQueryViewBuiltBeforeQueryExecution("SELECT k FROM %s WHERE x NOT CONTAINS 3", 1);
    }

    /**
     * A {@code CONTAINS ELEMENT} group builds one {@link QueryView} per sub-predicate, sequentially and with no
     * cross-index atomicity: a flush landing between two {@link QueryController#getQueryView} calls makes the
     * views disagree on the sources they cover (the first view sees the data in a memtable, the second only in
     * its flushed sstable). The per-source pairing of {@code QueryController#buildNestedIterator} would then
     * silently drop the true match (the row is in no source that both views cover), and the per-element row
     * post-filter can only remove candidates, never resurrect them. The group must detect the skew and degrade
     * to the row-level plan, where each sub-predicate is served completely by its own view.
     */
    @Test
    public void testFlushBetweenNestedQueryViewBuilds() throws Throwable
    {
        String type = createType("CREATE TYPE %s (city text, zip text)");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, people list<frozen<" + type + ">>)");

        createIndex("CREATE CUSTOM INDEX nested_skew_city ON %s(values(people).city) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX nested_skew_zip ON %s(values(people).zip) USING 'StorageAttachedIndex'");

        // the true match, in the memtable only: the first view covers it via the memtable, the second view
        // (built after the concurrent flush) only via the flushed sstable
        execute("INSERT INTO %s (k, people) VALUES (1, [{city: 'Paris', zip: '75001'}])");
        // a cross-element trap: candidate for the row-level AND, removed by the per-element post-filter
        execute("INSERT INTO %s (k, people) VALUES (2, [{city: 'Paris', zip: '11111'}, {city: 'Lyon', zip: '75001'}])");

        testFlushAfterQueryViewBuiltBeforeQueryExecution(
            "SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND zip = '75001')", 1);
    }

    /**
     * Unit-level pinning of the mismatch detection {@link QueryController#buildNestedIterator} relies on:
     * per-source pairing is only sound when every sub-predicate's view covers exactly the same memtables (by
     * identity) and sstables (by {@link Descriptor}); any disagreement must be reported so the caller degrades
     * to the skew-safe row-level plan.
     */
    @Test
    public void testNestedSourceAgreementDetection()
    {
        Descriptor s1 = descriptor(1);
        Descriptor s2 = descriptor(2);
        Descriptor s3 = descriptor(3);
        Memtable m1 = Mockito.mock(Memtable.class);
        Memtable m2 = Mockito.mock(Memtable.class);

        // identical sources agree, including the empty-table case
        assertTrue(QueryController.sourcesAgree(List.of(Set.of(s1, s2), Set.of(s2, s1)), List.of(Set.of(m1), Set.of(m1))));
        assertTrue(QueryController.sourcesAgree(List.of(Set.of(), Set.of()), List.of(Set.of(), Set.of())));

        // flush skew: the first view covers memtable m1, the second only its flushed sstable s1
        assertFalse(QueryController.sourcesAgree(List.of(Set.of(), Set.of(s1)), List.of(Set.of(m1), Set.of())));

        // memtable-only skew (e.g. a new memtable appearing between the view builds)
        assertFalse(QueryController.sourcesAgree(List.of(Set.of(s1), Set.of(s1)), List.of(Set.of(m1), Set.of(m1, m2))));

        // compaction skew: the first view covers the input sstables, the second the compacted output
        assertFalse(QueryController.sourcesAgree(List.of(Set.of(s1, s2), Set.of(s3)), List.of(Set.of(m1), Set.of(m1))));

        // more than two views: any single disagreeing view is a mismatch
        assertFalse(QueryController.sourcesAgree(List.of(Set.of(s1), Set.of(s1), Set.of(s1, s2)),
                                                 List.of(Set.of(m1), Set.of(m1), Set.of(m1))));
        assertTrue(QueryController.sourcesAgree(List.of(Set.of(s1), Set.of(s1), Set.of(s1)),
                                                List.of(Set.of(m1), Set.of(m1), Set.of(m1))));
    }

    private static Descriptor descriptor(int generation)
    {
        return new Descriptor(new File("/tmp/nested-skew-test/ks/tab"), "ks", "tab", new SequenceBasedSSTableId(generation));
    }

    private void testFlushAfterQueryViewBuiltBeforeQueryExecution(String query, int expectedRowCount) throws Throwable
    {
        // We use a barrier to trigger flush at precisely the right time
        var viewBuildPoint = InvokePointBuilder.newInvokePoint().onClass(QueryView.Builder.class).onMethod("build").atExit();
        var viewBuildBarrier = Injections.newBarrier("pause_query_view_build", 2, false).add(viewBuildPoint).build();
        var getViewPoint = InvokePointBuilder.newInvokePoint().onClass(QueryController.class).onMethod("getQueryView").atExit();
        var getViewBarrier = Injections.newBarrier("pause_get_query_view", 2, false).add(getViewPoint).build();
        Injections.inject(viewBuildBarrier, getViewBarrier);

        // Flush in a separate thread to allow the query to run concurrently
        ForkJoinPool.commonPool().submit(() -> {
            try
            {
                viewBuildBarrier.arrive();
                flush();
                getViewBarrier.arrive();
            }
            catch (InterruptedException t)
            {
                throw new RuntimeException(t);
            }
        });

        assertRowCount(execute(query), expectedRowCount);
        assertEquals("Confirm that we hit the barrier", 0, viewBuildBarrier.getCount());
        assertEquals("Confirm that we hit the barrier", 0, getViewBarrier.getCount());
    }
}