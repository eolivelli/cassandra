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

import java.util.HashSet;
import java.util.Set;

import org.junit.Test;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.SAITester;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;

/**
 * End-to-end query tests for SAI indexes on fields nested inside UDT columns, e.g.
 * {@code CREATE CUSTOM INDEX ON tab(addr.city)} queried with {@code WHERE addr.city = 'Paris'}
 * (opensearch-catchup W2-T3/T4, nested-data stage N1).
 *
 * Covers frozen and non-frozen UDT columns, text and numeric terminal fields, nested UDTs (depth 2), the
 * memtable-only / flushed / compacted matrix, field-level updates and deletions on non-frozen columns, TTLs,
 * null fields, multiple path indexes on the same column, filtering-only execution with ALLOW FILTERING, and
 * validation errors.
 */
public class UdtPathQueryTest extends SAITester
{
    private String createAddressType()
    {
        String geoType = createType("CREATE TYPE %s (lat double, lon double)");
        return createType("CREATE TYPE %s (city text, zip text, geo frozen<" + geoType + ">)");
    }

    private void createAddressTable(boolean frozen)
    {
        String type = createAddressType();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, addr " + (frozen ? "frozen<" + type + ">" : type) + ')');
    }

    private void insertAddresses()
    {
        execute("INSERT INTO %s (k, addr) VALUES (1, {city: 'Paris', zip: '75001', geo: {lat: 48.85, lon: 2.35}})");
        execute("INSERT INTO %s (k, addr) VALUES (2, {city: 'Paris', zip: '75002', geo: {lat: 48.87, lon: 2.34}})");
        execute("INSERT INTO %s (k, addr) VALUES (3, {city: 'London', zip: 'SW1A', geo: {lat: 51.50, lon: -0.12}})");
        execute("INSERT INTO %s (k, addr) VALUES (4, {city: 'Lyon', zip: '69001'})");         // null geo
        execute("INSERT INTO %s (k, addr) VALUES (5, {zip: '00000', geo: {lat: 0.0, lon: 0.0}})"); // null city
        execute("INSERT INTO %s (k) VALUES (6)");                                             // no addr at all
    }

    private void assertAddressQueries()
    {
        // EQ on a text field
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city = 'Paris'"), row(1), row(2));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city = 'London'"), row(3));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city = 'Berlin'"));

        // slices on a nested (depth 2) numeric field
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.geo.lat >= 48.0 AND addr.geo.lat < 49.0"), row(1), row(2));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.geo.lat > 48.85"), row(2), row(3));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.geo.lat <= 48.85"), row(1), row(5));

        // AND of two different paths on the same column
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city = 'Paris' AND addr.geo.lat > 48.86"), row(2));
    }

    /**
     * Counter for explicit index names: CQLTester's generated-index-name prediction (used by createIndex to
     * wait for the index to become queryable) doesn't understand field-path targets, so all indexes in this
     * test are created with explicit names.
     */
    private static int indexCounter = 0;

    private String createPathIndex(String target)
    {
        return createIndex(String.format("CREATE CUSTOM INDEX udt_path_idx_%d ON %%s(%s) USING 'StorageAttachedIndex'", indexCounter++, target));
    }

    private void indexAddressPaths()
    {
        createPathIndex("addr.city");
        createPathIndex("addr.geo.lat");
    }

    @Test
    public void testFrozenUdtPathQueries()
    {
        createAddressTable(true);
        indexAddressPaths();
        insertAddresses();

        for (int i = 0; i < 3; i++)
        {
            assertAddressQueries();
            if (i == 0)
                flush();
            else if (i == 1)
                compact();
        }
    }

    @Test
    public void testNonFrozenUdtPathQueries()
    {
        createAddressTable(false);
        indexAddressPaths();
        insertAddresses();

        for (int i = 0; i < 3; i++)
        {
            assertAddressQueries();
            if (i == 0)
                flush();
            else if (i == 1)
                compact();
        }
    }

    @Test
    public void testIndexBuildOnExistingData()
    {
        // data written and flushed before the indexes exist exercises the initial-build path
        createAddressTable(false);
        insertAddresses();
        flush();
        execute("UPDATE %s SET addr.city = 'Paris' WHERE k = 4");
        flush();

        indexAddressPaths();

        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city = 'Paris'"), row(1), row(2), row(4));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.geo.lat >= 48.0 AND addr.geo.lat < 49.0"), row(1), row(2));
    }

    @Test
    public void testLikePrefixOnUdtPath()
    {
        for (boolean frozen : new boolean[]{ true, false })
        {
            createAddressTable(frozen);
            createPathIndex("addr.city");
            insertAddresses();

            for (int i = 0; i < 3; i++)
            {
                assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city LIKE 'Par%%'"), row(1), row(2));
                assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city LIKE 'L%%'"), row(3), row(4));
                assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city LIKE 'Paris%%'"), row(1), row(2));
                assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city LIKE 'Q%%'"));

                // non-prefix LIKE variants are served by automaton intersection with the terms dictionary since
                // opensearch-catchup W3-T8 (see AutomatonQueryTest)
                assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city LIKE '%%aris'"), row(1), row(2));
                assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city LIKE '%%ari%%'"), row(1), row(2));
                assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city LIKE 'P%%s'"), row(1), row(2));

                if (i == 0)
                    flush();
                else if (i == 1)
                    compact();
            }
        }
    }

    @Test
    public void testLikeComplexityGuardOnUdtPath()
    {
        createAddressTable(false);
        createPathIndex("addr.city");
        insertAddresses();

        // A generic LIKE pattern ('a%a%a%...a', LIKE_MATCHES) whose NFA-to-DFA determinization exceeds the
        // Lucene work limit must fail at the coordinator with a clear invalid-request "Invalid pattern" error
        // from the eager compile in UdtFieldRestriction.Like#addToRowFilter, exactly like the whole-column
        // path (AutomatonQueryTest#testLikeComplexityGuard). Before that eager compile the first compile
        // happened on the replicas, mid-read, and surfaced as a generic read failure with an UNKNOWN reason.
        StringBuilder pattern = new StringBuilder();
        for (int i = 0; i < 1000; i++)
            pattern.append("a%");
        pattern.append('a');
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE addr.city LIKE ?", pattern.toString()))
            .hasMessageContaining("Invalid pattern");

        // ... while reasonable generic patterns on the same path keep working
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city LIKE 'P%%s'"), row(1), row(2));
    }

    @Test
    public void testAllowFilteringWithoutIndex()
    {
        for (boolean frozen : new boolean[]{ true, false })
        {
            createAddressTable(frozen);
            insertAddresses();
            flush();

            // without an index the query demands ALLOW FILTERING...
            assertInvalidThrowMessage("ALLOW FILTERING",
                                      InvalidRequestException.class,
                                      "SELECT k FROM %s WHERE addr.city = 'Paris'");

            // ... and with it, the FieldPathExpression post-filter alone produces correct results
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city = 'Paris' ALLOW FILTERING"), row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.geo.lat >= 48.0 AND addr.geo.lat < 49.0 ALLOW FILTERING"), row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city != 'Paris' ALLOW FILTERING"), row(3), row(4));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city = 'Paris' AND addr.zip = '75002' ALLOW FILTERING"), row(2));
        }
    }

    @Test
    public void testIndexedResultsMatchAllowFilteringGroundTruth()
    {
        createAddressTable(false);
        indexAddressPaths();
        createPathIndex("addr.zip");

        for (int k = 0; k < 100; k++)
        {
            String city = "city" + (k % 7);
            String zip = "zip" + (k % 13);
            double lat = (k % 30) + 0.5;
            execute("INSERT INTO %s (k, addr) VALUES (?, {city: '" + city + "', zip: '" + zip + "', geo: {lat: " + lat + ", lon: 0.0}})", k);
            if (k % 25 == 24)
                flush();
        }
        // some field-level updates to make it more interesting
        for (int k = 0; k < 100; k += 9)
            execute("UPDATE %s SET addr.city = 'city0' WHERE k = ?", k);

        String[] predicates =
        {
            "addr.city = 'city0'",
            "addr.city = 'city3' AND addr.zip = 'zip3'",
            "addr.geo.lat >= 10.0 AND addr.geo.lat < 20.0",
            "addr.city = 'city1' AND addr.geo.lat > 15.0",
            "addr.zip = 'zip7'",
        };

        for (String predicate : predicates)
        {
            Set<Integer> indexed = keys(execute("SELECT k FROM %s WHERE " + predicate));
            Set<Integer> filtered = keys(execute("SELECT k FROM %s WHERE " + predicate + " ALLOW FILTERING"));
            assertEquals("mismatch for predicate " + predicate, filtered, indexed);
        }
    }

    @Test
    public void testFieldUpdatesAcrossSSTables()
    {
        // Field-level updates of a non-frozen UDT across sstables: each sstable indexes its own cells, staleness
        // is corrected by post-filtering on the merged row.
        createAddressTable(false);
        createPathIndex("addr.city");
        createPathIndex("addr.zip");

        execute("INSERT INTO %s (k, addr) VALUES (1, {city: 'A', zip: 'z1', geo: {lat: 1.0, lon: 1.0}})");
        flush();

        execute("UPDATE %s SET addr.city = 'B' WHERE k = 1");
        flush();

        // the row must be found under the new value and not under the stale one
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city = 'B'"), row(1));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city = 'A'"));

        // the untouched field still matches (merged row combines cells from both sstables)
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.zip = 'z1'"), row(1));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city = 'B' AND addr.zip = 'z1'"), row(1));

        // another update, this time still in the memtable
        execute("UPDATE %s SET addr.city = 'C', addr.zip = 'z2' WHERE k = 1");
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city = 'C'"), row(1));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city = 'B'"));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.zip = 'z1'"));

        compact();
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city = 'C'"), row(1));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city = 'A'"));
    }

    @Test
    public void testFieldDeletionAndNullFields()
    {
        createAddressTable(false);
        createPathIndex("addr.city");

        execute("INSERT INTO %s (k, addr) VALUES (1, {city: 'Paris', zip: '75001'})");
        execute("INSERT INTO %s (k, addr) VALUES (2, {city: 'Paris', zip: '75002'})");
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city = 'Paris'"), row(1), row(2));

        // deleting the field (setting it to null) removes the row from the results
        execute("UPDATE %s SET addr.city = null WHERE k = 1");
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city = 'Paris'"), row(2));

        flush();
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city = 'Paris'"), row(2));

        // row deletion
        execute("DELETE FROM %s WHERE k = 2");
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city = 'Paris'"));

        compact();
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city = 'Paris'"));
    }

    @Test
    public void testTtlOnFieldCell() throws Throwable
    {
        createAddressTable(false);
        createPathIndex("addr.city");

        execute("INSERT INTO %s (k, addr) VALUES (1, {city: 'Rome', zip: 'r1'})");
        execute("UPDATE %s USING TTL 1 SET addr.city = 'Milan' WHERE k = 2");

        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city = 'Milan'"), row(2));

        // after the TTL expires the row no longer matches, even though the index still contains the term
        Thread.sleep(1500);
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city = 'Milan'"));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city = 'Rome'"), row(1));

        flush();
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city = 'Milan'"));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city = 'Rome'"), row(1));
    }

    @Test
    public void testTwoPathIndexesOnSameColumn()
    {
        // exercises the (column, path) re-keying in Operation/FilterTree: without it, the two predicates on the
        // same column would be merged into a single expression group and produce wrong results
        createAddressTable(false);
        createPathIndex("addr.city");
        createPathIndex("addr.zip");

        execute("INSERT INTO %s (k, addr) VALUES (1, {city: 'Paris', zip: '75001'})");
        execute("INSERT INTO %s (k, addr) VALUES (2, {city: 'Paris', zip: '75002'})");
        execute("INSERT INTO %s (k, addr) VALUES (3, {city: 'London', zip: '75001'})");

        for (int i = 0; i < 3; i++)
        {
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city = 'Paris' AND addr.zip = '75001'"), row(1));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city = 'Paris' AND addr.zip = '75002'"), row(2));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city = 'London' AND addr.zip = '75002'"));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city = 'London' AND addr.zip = '75001'"), row(3));

            // two text-path slices on the same column
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city >= 'P' AND addr.zip < '75002'"), row(1));

            if (i == 0)
                flush();
            else if (i == 1)
                compact();
        }
    }

    @Test
    public void testCaseInsensitiveOptionSmokeTest()
    {
        createAddressTable(true);
        createIndex(String.format("CREATE CUSTOM INDEX udt_path_idx_%d ON %%s(addr.city) USING 'StorageAttachedIndex' WITH OPTIONS = {'case_sensitive': 'false'}", indexCounter++));

        execute("INSERT INTO %s (k, addr) VALUES (1, {city: 'Paris', zip: '75001'})");
        execute("INSERT INTO %s (k, addr) VALUES (2, {city: 'LONDON', zip: 'SW1A'})");

        for (int i = 0; i < 2; i++)
        {
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city = 'PARIS'"), row(1));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city = 'paris'"), row(1));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city = 'london'"), row(2));

            if (i == 0)
                flush();
        }
    }

    @Test
    public void testCaseInsensitiveSliceConsistency()
    {
        createAddressTable(true);
        createIndex(String.format("CREATE CUSTOM INDEX udt_path_idx_%d ON %%s(addr.city) USING 'StorageAttachedIndex' WITH OPTIONS = {'case_sensitive': 'false'}", indexCounter++));

        execute("INSERT INTO %s (k, addr) VALUES (1, {city: 'paris', zip: '75001'})");
        execute("INSERT INTO %s (k, addr) VALUES (2, {city: 'ZURICH', zip: '8001'})");
        execute("INSERT INTO %s (k, addr) VALUES (3, {city: 'Berlin', zip: '10115'})");

        for (int i = 0; i < 2; i++)
        {
            // Slice expressions must carry the index analyzer into the coordinator post-filter like Eq does:
            // with raw byte comparison 'ZURICH' < 'paris' ('Z' sorts before 'p'), so without the analyzer the
            // post-filter would drop the row the case-insensitive index correctly matched.
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city > 'paris'"), row(2));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city >= 'berlin' AND addr.city < 'zurich'"), row(1), row(3));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city <= 'BERLIN'"), row(3));

            if (i == 0)
                flush();
        }
    }

    @Test
    public void testCaseInsensitiveLikeConsistency()
    {
        createAddressTable(true);
        createIndex(String.format("CREATE CUSTOM INDEX udt_path_idx_%d ON %%s(addr.city) USING 'StorageAttachedIndex' WITH OPTIONS = {'case_sensitive': 'false'}", indexCounter++));

        execute("INSERT INTO %s (k, addr) VALUES (1, {city: 'PARIS', zip: '75001'})");
        execute("INSERT INTO %s (k, addr) VALUES (2, {city: 'paramus', zip: '07652'})");
        execute("INSERT INTO %s (k, addr) VALUES (3, {city: 'London', zip: 'SW1A'})");

        for (int i = 0; i < 2; i++)
        {
            // LIKE expressions must carry the index analyzer into the coordinator post-filter like Eq and Slice
            // do: with raw byte comparison 'PARIS' does not start with 'par', so without the analyzer the
            // post-filter would drop the rows the case-insensitive index correctly matched.
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city LIKE 'par%%'"), row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city LIKE 'PAR%%'"), row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city LIKE 'lon%%'"), row(3));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city LIKE 'z%%'"));

            if (i == 0)
                flush();
        }
    }

    @Test
    public void testValidationErrors()
    {
        createAddressTable(true);
        createPathIndex("addr.city");
        execute("INSERT INTO %s (k, addr) VALUES (1, {city: 'Paris', zip: '75001'})");

        // unknown field
        assertInvalidThrowMessage("Unknown field 'country'",
                                  InvalidRequestException.class,
                                  "SELECT k FROM %s WHERE addr.country = 'FR'");

        // path through a non-UDT field
        assertInvalidThrowMessage("only UDT fields support field paths",
                                  InvalidRequestException.class,
                                  "SELECT k FROM %s WHERE addr.city.x = 'FR'");

        // path on a non-UDT column
        assertInvalidThrowMessage("only UDT fields support field paths",
                                  InvalidRequestException.class,
                                  "SELECT k FROM %s WHERE k.city = 'FR'");

        // query on an unindexed path is rejected without ALLOW FILTERING with a clear message
        assertInvalidThrowMessage("ALLOW FILTERING",
                                  InvalidRequestException.class,
                                  "SELECT k FROM %s WHERE addr.zip = '75001'");
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.zip = '75001' ALLOW FILTERING"), row(1));

        // an indexed path combined with equality on the same path twice
        assertInvalidThrowMessage("more than one relation",
                                  InvalidRequestException.class,
                                  "SELECT k FROM %s WHERE addr.city = 'Paris' AND addr.city = 'Lyon'");

        // ANALYZER_MATCHES (:) is not supported on paths yet
        assertInvalidThrowMessage("not supported on UDT field paths",
                                  InvalidRequestException.class,
                                  "SELECT k FROM %s WHERE addr.city : 'Paris'");

        // a whole-column predicate is not served by the path index
        assertInvalidThrowMessage("ALLOW FILTERING",
                                  InvalidRequestException.class,
                                  "SELECT k FROM %s WHERE addr = {city: 'Paris', zip: '75001'}");
    }

    @Test
    public void testNeqAndMixedOperators()
    {
        createAddressTable(false);
        indexAddressPaths();
        insertAddresses();

        for (int i = 0; i < 2; i++)
        {
            // NEQ combined with a range on the same (indexed, numeric) path
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.geo.lat >= 0.0 AND addr.geo.lat != 48.85"),
                                    row(2), row(3), row(5));

            // NEQ on a text path requires filtering (literal SAI indexes don't serve NEQ alone)
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city != 'Paris' ALLOW FILTERING"),
                                    row(3), row(4));

            if (i == 0)
                flush();
        }
    }

    @Test
    public void testFieldPathOnPrimaryKeyColumnsRejected()
    {
        String type = createAddressType();

        // clustering column: must be a clean InvalidRequest, not an UnsupportedOperationException from
        // UdtFieldRestriction.appendTo (nor a silently-dropped restriction)
        createTable("CREATE TABLE %s (k int, c frozen<" + type + ">, v int, PRIMARY KEY (k, c))");
        execute("INSERT INTO %s (k, c, v) VALUES (1, {city: 'Paris', zip: '75001'}, 10)");
        for (String query : new String[]{ "SELECT * FROM %s WHERE k = 1 AND c.city = 'Paris'",
                                          "SELECT * FROM %s WHERE k = 1 AND c.city = 'Paris' ALLOW FILTERING",
                                          "SELECT * FROM %s WHERE k = 1 AND c.city > 'A' ALLOW FILTERING" })
        {
            assertInvalidThrowMessage("regular and static columns",
                                      InvalidRequestException.class,
                                      query);
        }

        // partition key
        createTable("CREATE TABLE %s (pk frozen<" + type + "> PRIMARY KEY, v int)");
        execute("INSERT INTO %s (pk, v) VALUES ({city: 'Paris', zip: '75001'}, 10)");
        for (String query : new String[]{ "SELECT * FROM %s WHERE pk.city = 'Paris'",
                                          "SELECT * FROM %s WHERE pk.city = 'Paris' ALLOW FILTERING" })
        {
            assertInvalidThrowMessage("regular and static columns",
                                      InvalidRequestException.class,
                                      query);
        }
    }

    @Test
    public void testWholeColumnAndFieldPathConjunctsBothOrders()
    {
        String type = createAddressType();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, addr frozen<" + type + ">)");
        execute("INSERT INTO %s (k, addr) VALUES (1, {city: 'Paris', zip: '75001'})");
        execute("INSERT INTO %s (k, addr) VALUES (2, {city: 'Paris', zip: '75002'})");
        execute("INSERT INTO %s (k, addr) VALUES (3, {city: 'London', zip: 'SW1A'})");

        // whole-column EQ + field EQ on the same column are independent conjuncts, in both orders
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr = {city: 'Paris', zip: '75001'} AND addr.city = 'Paris' ALLOW FILTERING"),
                                row(1));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.city = 'Paris' AND addr = {city: 'Paris', zip: '75001'} ALLOW FILTERING"),
                                row(1));
        // contradictory conjuncts return no rows rather than erroring out
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr = {city: 'Paris', zip: '75001'} AND addr.city = 'London' ALLOW FILTERING"));

        // whole-column slice + field slice, both orders: no ClassCastException, both conjuncts filter
        // (the whole-column slice excludes row 3, the field slice excludes row 2)
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr > {city: 'M', zip: ''} AND addr.zip < '75002' ALLOW FILTERING"),
                                row(1));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE addr.zip < '75002' AND addr > {city: 'M', zip: ''} ALLOW FILTERING"),
                                row(1));
    }

    private static Set<Integer> keys(UntypedResultSet rs)
    {
        Set<Integer> result = new HashSet<>();
        for (UntypedResultSet.Row row : rs)
            result.add(row.getInt("k"));
        return result;
    }
}
