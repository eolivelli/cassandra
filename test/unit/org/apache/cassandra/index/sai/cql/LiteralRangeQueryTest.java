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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import org.junit.Test;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.plan.QueryController;
import org.apache.cassandra.utils.FastByteOperations;

import static org.junit.Assert.assertEquals;

/**
 * Tests range queries ({@code >}, {@code >=}, {@code <}, {@code <=} and combined ranges) on string columns with
 * a non-analyzed SAI index, comparing the results against ground truth computed with the same semantics as
 * {@link UTF8Type#compare} across the memtable-only / flushed / compacted matrix.
 */
public class LiteralRangeQueryTest extends SAITester
{
    private static final long SEED = System.nanoTime();
    // The empty string is a valid indexable value and range bound; including it here makes the randomized
    // matrix occasionally produce empty values and empty bounds.
    private static final String[] ALPHABET = { "", "a", "b", "c", "z", "A", "Z", "0", "9", " ", "~", "é", "ß", "日", "本", "ÿ", "😀" };

    private final Random random = new Random(SEED);

    @Test
    public void testRandomizedRanges()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");

        Map<Integer, String> rows = new HashMap<>();

        // memtable-only
        insertRandomRows(rows, 0, 100);
        verifyRandomizedRanges(rows);

        // flushed sstable + memtable
        flush();
        insertRandomRows(rows, 100, 200);
        verifyRandomizedRanges(rows);

        // two sstables
        flush();
        verifyRandomizedRanges(rows);

        // compacted
        compact();
        verifyRandomizedRanges(rows);
    }

    @Test
    public void testFixedBoundaries()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 1, "a");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 2, "ab");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 3, "abc");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 4, "b");

        for (int i = 0; i < 3; i++)
        {
            // exclusive bounds must not include the bound itself, but must include its extensions
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v > 'a'"), row(2), row(3), row(4));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v >= 'a'"), row(1), row(2), row(3), row(4));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v < 'ab'"), row(1));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v <= 'ab'"), row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v > 'a' AND v < 'b'"), row(2), row(3));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v >= 'ab' AND v <= 'abc'"), row(2), row(3));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v > 'ab' AND v <= 'abc'"), row(3));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v > 'b'"));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v >= ''"), row(1), row(2), row(3), row(4));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v > ''"), row(1), row(2), row(3), row(4));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v < ''"));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v <= ''"));
            // contradictory ranges match nothing
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v > 'b' AND v < 'a'"));

            if (i == 0)
                flush();
            else if (i == 1)
                compact();
        }
    }

    @Test
    public void testEmptyStringValueBoundaries()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 1, "");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 2, "a");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 3, "ab");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 4, "b");

        for (int i = 0; i < 3; i++)
        {
            // the empty term sorts before every other term
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v >= ''"), row(1), row(2), row(3), row(4));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v > ''"), row(2), row(3), row(4));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v <= ''"), row(1));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v < ''"));
            // ranges with a non-empty lower bound never match the empty term
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v < 'a'"), row(1));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v <= 'a'"), row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v >= 'a'"), row(2), row(3), row(4));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v > '' AND v < 'b'"), row(2), row(3));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v >= '' AND v <= 'a'"), row(1), row(2));

            if (i == 0)
                flush();
            else if (i == 1)
                compact();
        }
    }

    @Test
    public void testContradictoryRangesWithTermStatistics()
    {
        // Regression test (opensearch-catchup W3-T1 review): with term-statistics-based query optimization
        // enabled, a contradictory range whose bounds both lie strictly inside the indexed [minTerm, maxTerm]
        // used to trip an assert in the memtable selectivity estimator (TrieMemoryIndex#estimateNumRowsInTermRange).
        // Contradictions cannot be rejected at prepare time, since the bounds may be bind markers.
        boolean savedUseTermStats = QueryController.QUERY_OPT_USE_TERM_STATS;
        QueryController.QUERY_OPT_USE_TERM_STATS = true;
        try
        {
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
            createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");

            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 1, "a");
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 2, "ab");
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 3, "b");
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 4, "c");

            for (int i = 0; i < 3; i++)
            {
                // interior contradiction: both bounds sort strictly inside [minTerm, maxTerm]
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v > ? AND v < ?", "b", "ab"));
                // min/max-coincident contradiction: bounds equal to maxTerm and minTerm respectively
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v >= ? AND v <= ?", "c", "a"));
                // sanity check: a valid interior range still matches
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v > ? AND v < ?", "ab", "c"), row(3));

                if (i == 0)
                    flush();
                else if (i == 1)
                    compact();
            }
        }
        finally
        {
            QueryController.QUERY_OPT_USE_TERM_STATS = savedUseTermStats;
        }
    }

    @Test
    public void testCaseInsensitiveRange()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = { 'case_sensitive' : 'false' }");

        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 1, "Apple");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 2, "banana");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 3, "Cherry");

        for (int i = 0; i < 2; i++)
        {
            // bounds and indexed terms are both lowercased, so ranges have case-insensitive semantics
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v > 'APPLE'"), row(2), row(3));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v >= 'apple'"), row(1), row(2), row(3));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v < 'CHERRY'"), row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v >= 'B' AND v <= 'c'"), row(2));

            if (i == 0)
                flush();
        }
    }

    @Test
    public void testAnalyzedIndexRejectsRange()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = " +
                    "{ 'index_analyzer' : '{ \"tokenizer\" : { \"name\" : \"standard\" } }' }");

        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 1, "some text");

        assertInvalidMessage(String.format(StatementRestrictions.HAS_UNSUPPORTED_INDEX_RESTRICTION_MESSAGE_SINGLE, 'v'),
                             "SELECT pk FROM %s WHERE v > 'a'");
        assertInvalidMessage(String.format(StatementRestrictions.HAS_UNSUPPORTED_INDEX_RESTRICTION_MESSAGE_SINGLE, 'v'),
                             "SELECT pk FROM %s WHERE v >= 'a' AND v < 'z'");
    }

    @Test
    public void testReversedClusteringColumnUsesFiltering()
    {
        // A DESC (reversed) clustering column stores raw literal bytes in the trie but the range machinery
        // swaps the bounds for reversed types, so the index must not serve literal ranges on it: ranges again
        // require ALLOW FILTERING (as before literal ranges were index-served) and return base-type-order
        // results (regression test for the wrong-rows bug where 'ck > a' returned no rows on a DESC text
        // clustering column).
        createTable("CREATE TABLE %s (pk int, ck text, v int, PRIMARY KEY (pk, ck)) WITH CLUSTERING ORDER BY (ck DESC)");
        createIndex("CREATE CUSTOM INDEX ON %s(ck) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", 1, "a", 1);
        execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", 2, "m", 2);
        execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", 3, "z", 3);

        for (int i = 0; i < 3; i++)
        {
            assertRowsIgnoringOrder(execute("SELECT v FROM %s WHERE ck > 'a' ALLOW FILTERING"), row(2), row(3));
            assertRowsIgnoringOrder(execute("SELECT v FROM %s WHERE ck >= 'a' ALLOW FILTERING"), row(1), row(2), row(3));
            assertRowsIgnoringOrder(execute("SELECT v FROM %s WHERE ck < 'z' ALLOW FILTERING"), row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT v FROM %s WHERE ck >= 'm' AND ck < 'z' ALLOW FILTERING"), row(2));
            // equality on the reversed clustering column still works through the index
            assertRowsIgnoringOrder(execute("SELECT v FROM %s WHERE ck = 'm'"), row(2));

            if (i == 0)
                flush();
            else if (i == 1)
                compact();
        }
    }

    @Test
    public void testCollectionsUnaffected()
    {
        // Range queries over map entries keep working as before
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, m map<text, text>)");
        createIndex("CREATE CUSTOM INDEX ON %s(entries(m)) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (pk, m) VALUES (?, ?)", 1, map("k", "a"));
        execute("INSERT INTO %s (pk, m) VALUES (?, ?)", 2, map("k", "b"));

        for (int i = 0; i < 2; i++)
        {
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE m['k'] > 'a'"), row(2));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE m['k'] >= 'a'"), row(1), row(2));

            if (i == 0)
                flush();
        }
    }

    private void insertRandomRows(Map<Integer, String> rows, int from, int to)
    {
        for (int pk = from; pk < to; pk++)
        {
            String value = randomString();
            rows.put(pk, value);
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, value);
        }
    }

    private void verifyRandomizedRanges(Map<Integer, String> rows)
    {
        List<String> values = new ArrayList<>(rows.values());
        for (int i = 0; i < 25; i++)
        {
            // draw bounds both from the indexed values and from random strings
            String lower = random.nextBoolean() ? values.get(random.nextInt(values.size())) : randomString();
            String upper = random.nextBoolean() ? values.get(random.nextInt(values.size())) : randomString();
            boolean lowerInclusive = random.nextBoolean();
            boolean upperInclusive = random.nextBoolean();

            verifyQuery(rows, "SELECT pk FROM %s WHERE v " + (lowerInclusive ? ">=" : ">") + " ?",
                        v -> satisfiesLower(v, lower, lowerInclusive), lower);
            verifyQuery(rows, "SELECT pk FROM %s WHERE v " + (upperInclusive ? "<=" : "<") + " ?",
                        v -> satisfiesUpper(v, upper, upperInclusive), upper);

            if (compare(lower, upper) <= 0)
            {
                verifyQuery(rows, "SELECT pk FROM %s WHERE v " + (lowerInclusive ? ">=" : ">") + " ? AND v " + (upperInclusive ? "<=" : "<") + " ?",
                            v -> satisfiesLower(v, lower, lowerInclusive) && satisfiesUpper(v, upper, upperInclusive),
                            lower, upper);
            }
        }
    }

    private interface Predicate
    {
        boolean test(String value);
    }

    private void verifyQuery(Map<Integer, String> rows, String query, Predicate predicate, Object... bindings)
    {
        List<Integer> expected = new ArrayList<>();
        for (Map.Entry<Integer, String> entry : rows.entrySet())
            if (predicate.test(entry.getValue()))
                expected.add(entry.getKey());

        UntypedResultSet result = execute(query, bindings);
        List<Integer> actual = new ArrayList<>();
        for (UntypedResultSet.Row row : result)
            actual.add(row.getInt("pk"));

        expected.sort(Integer::compareTo);
        actual.sort(Integer::compareTo);
        assertEquals("Seed: " + SEED + ", query: " + query + ", bindings: " + List.of(bindings), expected, actual);
    }

    private static boolean satisfiesLower(String value, String bound, boolean inclusive)
    {
        int cmp = compare(value, bound);
        return cmp > 0 || (cmp == 0 && inclusive);
    }

    private static boolean satisfiesUpper(String value, String bound, boolean inclusive)
    {
        int cmp = compare(value, bound);
        return cmp < 0 || (cmp == 0 && inclusive);
    }

    /**
     * Compares two strings with the same semantics as {@link UTF8Type#compare}, i.e. by unsigned comparison
     * of their UTF-8 encoded bytes.
     */
    private static int compare(String a, String b)
    {
        return FastByteOperations.compareUnsigned(UTF8Type.instance.decompose(a), UTF8Type.instance.decompose(b));
    }

    private String randomString()
    {
        int length = 1 + random.nextInt(8);
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < length; i++)
            sb.append(ALPHABET[random.nextInt(ALPHABET.length)]);
        return sb.toString();
    }
}
