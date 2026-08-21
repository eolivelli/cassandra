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
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;

import org.junit.Test;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.index.sai.SAITester;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import static org.junit.Assert.assertEquals;

/**
 * End-to-end tests for same-element nested predicates over collections of frozen UDT elements
 * ({@code col CONTAINS ELEMENT (field OP value AND ...)}, opensearch-catchup W2-T7/T8, nested-data stage N3a).
 *
 * Semantics under test: a row matches iff ONE element satisfies ALL sub-predicates of a group; cross-element
 * combinations must NOT match, even when per-path indexes make the row a candidate via row-level AND intersection.
 * Every scenario runs both index-backed (values(col).field SAI indexes, no ALLOW FILTERING) and post-filter-only
 * (no indexes, ALLOW FILTERING); the two must agree, ALLOW FILTERING being the ground truth.
 */
public class NestedElementQueryTest extends SAITester
{
    /** Counter for explicit index names (CQLTester's generated-name prediction doesn't understand path targets). */
    private static int indexCounter = 0;

    private String createPersonType()
    {
        return createType("CREATE TYPE %s (city text, zip text, age int)");
    }

    private void createPeopleTable(String collectionType)
    {
        String type = createPersonType();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, people " + String.format(collectionType, type) + ')');
    }

    private void createPathIndexes(String... targets)
    {
        for (String target : targets)
            createIndex(String.format("CREATE CUSTOM INDEX nested_q_idx_%d ON %%s(%s) USING 'StorageAttachedIndex'", indexCounter++, target));
    }

    private static String person(String city, String zip, int age)
    {
        return String.format("{city: '%s', zip: '%s', age: %d}", city, zip, age);
    }

    /**
     * Inserts the standard data set used by {@link #assertSameElementQueries}:
     * <ul>
     *   <li>k=1: single element Paris/75001/30</li>
     *   <li>k=2: the cross-element trap: Paris/11111/25 and Lyon/75001/40 (city and zip match in different elements)</li>
     *   <li>k=3: Paris/75002/35 and London/SW1A/20</li>
     *   <li>k=4: empty collection</li>
     *   <li>k=5: null collection column</li>
     *   <li>k=6: no row value at all beyond the key</li>
     * </ul>
     */
    private void insertPeople(String emptyCollectionLiteral, java.util.function.Function<List<String>, String> collectionLiteral)
    {
        execute("INSERT INTO %s (k, people) VALUES (1, " + collectionLiteral.apply(List.of(person("Paris", "75001", 30))) + ')');
        execute("INSERT INTO %s (k, people) VALUES (2, " + collectionLiteral.apply(List.of(person("Paris", "11111", 25),
                                                                                           person("Lyon", "75001", 40))) + ')');
        execute("INSERT INTO %s (k, people) VALUES (3, " + collectionLiteral.apply(List.of(person("Paris", "75002", 35),
                                                                                           person("London", "SW1A", 20))) + ')');
        execute("INSERT INTO %s (k, people) VALUES (4, " + emptyCollectionLiteral + ')');
        execute("INSERT INTO %s (k, people) VALUES (5, null)");
        execute("INSERT INTO %s (k) VALUES (6)");
    }

    private static String listLiteral(List<String> elements)
    {
        return '[' + String.join(", ", elements) + ']';
    }

    private static String setLiteral(List<String> elements)
    {
        return '{' + String.join(", ", elements) + '}';
    }

    private static String mapLiteral(List<String> elements)
    {
        StringBuilder sb = new StringBuilder("{");
        for (int i = 0; i < elements.size(); i++)
        {
            if (i > 0)
                sb.append(", ");
            sb.append("'key").append(i).append("': ").append(elements.get(i));
        }
        return sb.append('}').toString();
    }

    private void assertSameElementQueries(String filtering)
    {
        // same-element true: one element satisfies both predicates
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND zip = '75001')" + filtering),
                                row(1));

        // cross-element rejection (the core test): k=2 has Paris in one element and 75001 in another; the
        // row-level AND of per-path indexes matches k=2, but per-element evaluation must reject it
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND zip = '11111')" + filtering),
                                row(2));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Lyon' AND zip = '75001')" + filtering),
                                row(2));

        // single-predicate groups (ANY-element semantics of one predicate)
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris')" + filtering),
                                row(1), row(2), row(3));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (zip = '75001')" + filtering),
                                row(1), row(2));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Berlin')" + filtering));

        // slices in groups, same-element with the city predicate
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND age >= 30 AND age < 40)" + filtering),
                                row(1), row(3));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND age > 25)" + filtering),
                                row(1), row(3));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (age >= 40)" + filtering),
                                row(2));
        // k=2 has age 25 (Paris) and 40 (Lyon): no single element is both Paris and >= 40
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND age >= 40)" + filtering));

        // multiple CONTAINS ELEMENT groups are independent conjuncts: k=2 satisfies (city='Paris') with one
        // element and (zip='75001') with another
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris') " +
                                        "AND people CONTAINS ELEMENT (zip = '75001')" + filtering),
                                row(1), row(2));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND age < 30) " +
                                        "AND people CONTAINS ELEMENT (city = 'Lyon' AND age >= 40)" + filtering),
                                row(2));
    }

    private void assertSameElementQueriesAcrossFlushAndCompact(String filtering)
    {
        for (int i = 0; i < 3; i++)
        {
            assertSameElementQueries(filtering);
            if (i == 0)
                flush();
            else if (i == 1)
                compact();
        }
    }

    @Test
    public void testListPostFilterOnly()
    {
        createPeopleTable("list<frozen<%s>>");
        insertPeople("[]", NestedElementQueryTest::listLiteral);
        assertSameElementQueriesAcrossFlushAndCompact(" ALLOW FILTERING");
    }

    @Test
    public void testListWithIndexes()
    {
        createPeopleTable("list<frozen<%s>>");
        createPathIndexes("values(people).city", "values(people).zip", "values(people).age");
        insertPeople("[]", NestedElementQueryTest::listLiteral);
        assertSameElementQueriesAcrossFlushAndCompact("");
        // index-backed and post-filter-only execution must agree
        assertSameElementQueriesAcrossFlushAndCompact(" ALLOW FILTERING");
    }

    /**
     * Regression test (review round 2, M12): a CONTAINS ELEMENT group is executed as one index scan per
     * sub-predicate, but the query plan used to register only ONE of the serving indexes — the others bypassed
     * the queryability gate, so a group scanning a still-building index silently dropped rows from the
     * intersection. Every serving index must be part of the plan, making the gate reject the query loudly.
     */
    @Test
    public void testNonQueryableSubPredicateIndexFailsLoudly()
    {
        createPeopleTable("list<frozen<%s>>");
        createPathIndexes("values(people).city", "values(people).age");
        insertPeople("[]", NestedElementQueryTest::listLiteral);
        flush();

        String query = "SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND age >= 30)";
        assertRowsIgnoringOrder(execute(query), row(1), row(3));

        // Make the age index non-queryable (as during an initial build): the query must fail loudly instead
        // of intersecting with the partially built index and silently missing rows
        SecondaryIndexManager indexManager = getCurrentColumnFamilyStore().indexManager;
        Index ageIndex = indexManager.listIndexes()
                                     .stream()
                                     .filter(index -> {
                                         String target = index.getIndexMetadata().options.get("target");
                                         return target != null && target.contains("age");
                                     })
                                     .findFirst()
                                     .orElseThrow();
        indexManager.makeIndexNonQueryable(ageIndex, Index.Status.FULL_REBUILD_STARTED);
        try
        {
            // The plan now carries the building index, so IndexStatusManager.filterForQuery excludes this
            // replica and the read fails loudly with INDEX_BUILD_IN_PROGRESS instead of returning missing rows
            assertThatThrownBy(() -> execute(query))
                .isInstanceOf(ReadFailureException.class)
                .hasMessageContaining("INDEX_BUILD_IN_PROGRESS");
        }
        finally
        {
            indexManager.makeIndexQueryable(ageIndex, Index.Status.BUILD_SUCCEEDED);
        }
        assertRowsIgnoringOrder(execute(query), row(1), row(3));
    }

    /**
     * Regression test (review round 2, m8): the per-sub-predicate index scans of a CONTAINS ELEMENT group
     * used to be invisible to the sai_sstable_indexes_per_query guardrail (the nested FilterTree carried an
     * empty expression map, so numSSTableIndexes() returned 0 and the guardrail never fired for this shape).
     */
    @Test
    public void testNestedGroupCountsTowardsIndexGuardrail()
    {
        createPeopleTable("list<frozen<%s>>");
        createPathIndexes("values(people).city", "values(people).age");
        insertPeople("[]", NestedElementQueryTest::listLiteral);
        flush();
        execute("INSERT INTO %s (k, people) VALUES (100, [" + person("Paris", "75001", 30) + "])");
        flush();
        execute("INSERT INTO %s (k, people) VALUES (101, [" + person("Paris", "75001", 31) + "])");
        flush();
        // 2 sub-predicate indexes x 3 sstables = 6 referenced sstable indexes

        int warnBefore = Guardrails.instance.getSaiSSTableIndexesPerQueryWarnThreshold();
        int failBefore = Guardrails.instance.getSaiSSTableIndexesPerQueryFailThreshold();
        Guardrails.instance.setSaiSSTableIndexesPerQueryThreshold(2, 3);
        try
        {
            assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND age >= 30)"))
                .hasMessageContaining("sai_sstable_indexes_per_query_fail_threshold");
        }
        finally
        {
            Guardrails.instance.setSaiSSTableIndexesPerQueryThreshold(warnBefore, failBefore);
        }
        // and with the guardrail back at its default the query works
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND age >= 30)"),
                                row(1), row(3), row(100), row(101));
    }

    @Test
    public void testListWithPartialIndexes()
    {
        // only city is indexed: zip/age sub-predicates are post-filter-only, the group still doesn't need
        // ALLOW FILTERING because one sub-predicate has an index
        createPeopleTable("list<frozen<%s>>");
        createPathIndexes("values(people).city");
        insertPeople("[]", NestedElementQueryTest::listLiteral);

        for (int i = 0; i < 3; i++)
        {
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND zip = '75001')"),
                                    row(1));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND zip = '11111')"),
                                    row(2));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND age >= 30 AND age < 40)"),
                                    row(1), row(3));

            // a group with no indexed sub-predicate still requires ALLOW FILTERING
            assertInvalidThrowMessage("ALLOW FILTERING", InvalidRequestException.class,
                                      "SELECT k FROM %s WHERE people CONTAINS ELEMENT (zip = '75001')");
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (zip = '75001') ALLOW FILTERING"),
                                    row(1), row(2));

            if (i == 0)
                flush();
            else if (i == 1)
                compact();
        }
    }

    @Test
    public void testSetPostFilterOnly()
    {
        createPeopleTable("set<frozen<%s>>");
        insertPeople("{}", NestedElementQueryTest::setLiteral);
        assertSameElementQueriesAcrossFlushAndCompact(" ALLOW FILTERING");
    }

    @Test
    public void testSetWithIndexes()
    {
        createPeopleTable("set<frozen<%s>>");
        createPathIndexes("values(people).city", "values(people).zip", "values(people).age");
        insertPeople("{}", NestedElementQueryTest::setLiteral);
        assertSameElementQueriesAcrossFlushAndCompact("");
        assertSameElementQueriesAcrossFlushAndCompact(" ALLOW FILTERING");
    }

    @Test
    public void testMapValuesPostFilterOnly()
    {
        // for maps the elements addressed by CONTAINS ELEMENT are the map values; keys are not addressable
        createPeopleTable("map<text, frozen<%s>>");
        insertPeople("{}", NestedElementQueryTest::mapLiteral);
        assertSameElementQueriesAcrossFlushAndCompact(" ALLOW FILTERING");
    }

    @Test
    public void testMapValuesWithIndexes()
    {
        createPeopleTable("map<text, frozen<%s>>");
        createPathIndexes("values(people).city", "values(people).zip", "values(people).age");
        insertPeople("{}", NestedElementQueryTest::mapLiteral);
        assertSameElementQueriesAcrossFlushAndCompact("");
        assertSameElementQueriesAcrossFlushAndCompact(" ALLOW FILTERING");
    }

    @Test
    public void testFrozenListPostFilterOnly()
    {
        // frozen outer collections are post-filter-only in this stage (no values() path indexes on frozen outers)
        createPeopleTable("frozen<list<frozen<%s>>>");
        insertPeople("[]", NestedElementQueryTest::listLiteral);
        assertSameElementQueriesAcrossFlushAndCompact(" ALLOW FILTERING");
    }

    @Test
    public void testFrozenMapPostFilterOnly()
    {
        createPeopleTable("frozen<map<text, frozen<%s>>>");
        insertPeople("{}", NestedElementQueryTest::mapLiteral);
        assertSameElementQueriesAcrossFlushAndCompact(" ALLOW FILTERING");
    }

    @Test
    public void testNestedUdtPathInGroup()
    {
        // sub-predicates can address nested (frozen) UDT fields: person.geo.lat
        String geoType = createType("CREATE TYPE %s (lat double, lon double)");
        String personType = createType("CREATE TYPE %s (city text, geo frozen<" + geoType + ">)");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, people list<frozen<" + personType + ">>)");
        createPathIndexes("values(people).city", "values(people).geo.lat");

        execute("INSERT INTO %s (k, people) VALUES (1, [{city: 'Paris', geo: {lat: 48.85, lon: 2.35}}])");
        execute("INSERT INTO %s (k, people) VALUES (2, [{city: 'Paris', geo: {lat: 1.0, lon: 1.0}}, {city: 'Oslo', geo: {lat: 59.91, lon: 10.75}}])");
        execute("INSERT INTO %s (k, people) VALUES (3, [{city: 'Paris'}])"); // null geo

        for (String filtering : new String[]{ "", " ALLOW FILTERING" })
        {
            for (int i = 0; i < 2; i++)
            {
                assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND geo.lat >= 40.0)" + filtering),
                                        row(1));
                assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (geo.lat >= 40.0)" + filtering),
                                        row(1), row(2));
                // k=2: Paris element has lat 1.0, Oslo element has lat 59.91 - cross-element must not match
                assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Oslo' AND geo.lat < 50.0)" + filtering));
                if (i == 0)
                    flush();
            }
        }
    }

    @Test
    public void testElementRemovalAndOverwrite()
    {
        createPeopleTable("set<frozen<%s>>");
        createPathIndexes("values(people).city", "values(people).zip");

        execute("INSERT INTO %s (k, people) VALUES (1, {" + person("Paris", "75001", 30) + ", " + person("Lyon", "69001", 40) + "})");
        flush();

        // remove the Paris element in a later write: the stale per-path index entries in the first sstable may
        // still nominate the row, but the merged-row evaluation must see the tombstone
        execute("UPDATE %s SET people = people - {" + person("Paris", "75001", 30) + "} WHERE k = 1");

        for (int i = 0; i < 3; i++)
        {
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND zip = '75001')"));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris') ALLOW FILTERING"));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Lyon' AND zip = '69001')"), row(1));
            if (i == 0)
                flush();
            else if (i == 1)
                compact();
        }

        // full collection overwrite replaces all elements
        execute("INSERT INTO %s (k, people) VALUES (2, {" + person("Berlin", "10115", 50) + "})");
        flush();
        execute("INSERT INTO %s (k, people) VALUES (2, {" + person("Madrid", "28001", 60) + "})");

        for (int i = 0; i < 3; i++)
        {
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Berlin' AND zip = '10115')"));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Madrid' AND zip = '28001')"), row(2));
            if (i == 0)
                flush();
            else if (i == 1)
                compact();
        }
    }

    @Test
    public void testMultiSSTableRows()
    {
        // elements of the same row spread across sstables: element A (matching city) in sstable 1, element B
        // (matching zip) appended in sstable 2. The merged row has both elements, but no single element matches
        // both predicates, so the row must NOT match the group.
        createPeopleTable("list<frozen<%s>>");
        createPathIndexes("values(people).city", "values(people).zip");

        execute("INSERT INTO %s (k, people) VALUES (1, [" + person("Paris", "11111", 30) + "])");
        flush();
        execute("UPDATE %s SET people = people + [" + person("Lyon", "75001", 40) + "] WHERE k = 1");
        flush();

        // each sstable index nominates k=1 for its own sub-predicate: the row-level AND matches, the per-element
        // post-filter on the merged row must reject
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND zip = '75001')"));
        // ... while the two same-element combinations match
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND zip = '11111')"), row(1));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Lyon' AND zip = '75001')"), row(1));
        // ... and independent groups across elements match
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris') " +
                                        "AND people CONTAINS ELEMENT (zip = '75001')"), row(1));

        compact();

        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND zip = '75001')"));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Lyon' AND zip = '75001')"), row(1));

        // same-element data split across sstables the other way: a list overwrite in a later sstable replaces
        // the collection, so only the new elements count
        execute("INSERT INTO %s (k, people) VALUES (2, [" + person("Rome", "00100", 20) + "])");
        flush();
        execute("INSERT INTO %s (k, people) VALUES (2, [" + person("Rome", "00184", 25) + "])");
        flush();

        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Rome' AND zip = '00100')"));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Rome' AND zip = '00184')"), row(2));
    }

    @Test
    public void testRidingOtherPredicates()
    {
        // an unindexed CONTAINS ELEMENT group can ride another SAI predicate without ALLOW FILTERING... no:
        // it still requires ALLOW FILTERING (no index supports it), but with ALLOW FILTERING it must be evaluated
        // correctly through the SAI FilterTree of the other predicate.
        String type = createPersonType();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, tag text, people list<frozen<" + type + ">>)");
        createIndex("CREATE CUSTOM INDEX ON %s(tag) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (k, tag, people) VALUES (1, 'a', [" + person("Paris", "75001", 30) + "])");
        execute("INSERT INTO %s (k, tag, people) VALUES (2, 'a', [" + person("Paris", "11111", 25) + ", " + person("Lyon", "75001", 40) + "])");
        execute("INSERT INTO %s (k, tag, people) VALUES (3, 'b', [" + person("Paris", "75001", 30) + "])");

        for (int i = 0; i < 3; i++)
        {
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE tag = 'a' AND people CONTAINS ELEMENT (city = 'Paris' AND zip = '75001') ALLOW FILTERING"),
                                    row(1));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE tag = 'a' AND people CONTAINS ELEMENT (city = 'Paris') ALLOW FILTERING"),
                                    row(1), row(2));
            if (i == 0)
                flush();
            else if (i == 1)
                compact();
        }
    }

    @Test
    public void testPlainContainsAndContainsElementCoexist()
    {
        String type = createPersonType();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, people list<frozen<" + type + ">>)");

        execute("INSERT INTO %s (k, people) VALUES (1, [" + person("Paris", "75001", 30) + "])");
        execute("INSERT INTO %s (k, people) VALUES (2, [" + person("Paris", "11111", 25) + "])");

        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS " + person("Paris", "75001", 30) +
                                        " AND people CONTAINS ELEMENT (city = 'Paris') ALLOW FILTERING"),
                                row(1));
    }

    @Test
    public void testGrammarRegressionsAndErrors()
    {
        String type = createPersonType();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, people list<frozen<" + type + ">>, " +
                    "tuples set<frozen<tuple<text, text>>>)");

        execute("INSERT INTO %s (k, v, people, tuples) VALUES (1, 0, [" + person("Paris", "75001", 30) + "], {('a', 'b')})");

        // regression: CONTAINS with a tuple literal (a term starting with '(') still parses
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE tuples CONTAINS ('a', 'b') ALLOW FILTERING"), row(1));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE tuples CONTAINS ('a', 'c') ALLOW FILTERING"));

        // unknown field errors clearly
        assertInvalidThrowMessage("Unknown field 'country'", InvalidRequestException.class,
                                  "SELECT k FROM %s WHERE people CONTAINS ELEMENT (country = 'FR') ALLOW FILTERING");

        // non-UDT intermediate segment
        assertInvalidThrowMessage("only UDT fields support field paths", InvalidRequestException.class,
                                  "SELECT k FROM %s WHERE people CONTAINS ELEMENT (city.x = 'FR') ALLOW FILTERING");

        // CONTAINS ELEMENT on a non-collection column
        assertInvalidThrowMessage("Cannot use CONTAINS ELEMENT on non-collection column v", InvalidRequestException.class,
                                  "SELECT k FROM %s WHERE v CONTAINS ELEMENT (city = 'Paris') ALLOW FILTERING");

        // CONTAINS ELEMENT on a collection of non-UDT elements
        assertInvalidThrowMessage("must be a user type", InvalidRequestException.class,
                                  "SELECT k FROM %s WHERE tuples CONTAINS ELEMENT (city = 'Paris') ALLOW FILTERING");

        // unsupported operators inside the group
        assertInvalidThrowMessage("only =, <, <=, > and >= are supported", InvalidRequestException.class,
                                  "SELECT k FROM %s WHERE people CONTAINS ELEMENT (city != 'Paris') ALLOW FILTERING");
        assertInvalidThrowMessage("only =, <, <=, > and >= are supported", InvalidRequestException.class,
                                  "SELECT k FROM %s WHERE people CONTAINS ELEMENT (city : 'Paris') ALLOW FILTERING");

        // no index: ALLOW FILTERING required
        assertInvalidThrowMessage("ALLOW FILTERING", InvalidRequestException.class,
                                  "SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris')");
    }

    @Test
    public void testRejectedOnPrimaryKeyColumns()
    {
        // CONTAINS ELEMENT groups are evaluated by the row filter and can never restrict the partition key or
        // clustering: they must be rejected with a clean invalid-request error (never an UnsupportedOperationException
        // from the key/clustering bounds machinery), with and without ALLOW FILTERING.

        // frozen-collection partition key
        String type = createPersonType();
        createTable("CREATE TABLE %s (pk frozen<list<frozen<" + type + ">>> PRIMARY KEY, v int)");
        assertInvalidThrowMessage("CONTAINS ELEMENT restrictions are only supported on regular and static columns, cannot restrict pk",
                                  InvalidRequestException.class,
                                  "SELECT v FROM %s WHERE pk CONTAINS ELEMENT (city = 'Paris')");
        assertInvalidThrowMessage("CONTAINS ELEMENT restrictions are only supported on regular and static columns, cannot restrict pk",
                                  InvalidRequestException.class,
                                  "SELECT v FROM %s WHERE pk CONTAINS ELEMENT (city = 'Paris') ALLOW FILTERING");

        // frozen-collection clustering column
        createTable("CREATE TABLE %s (k int, ck frozen<list<frozen<" + type + ">>>, v int, PRIMARY KEY (k, ck))");
        assertInvalidThrowMessage("CONTAINS ELEMENT restrictions are only supported on regular and static columns, cannot restrict ck",
                                  InvalidRequestException.class,
                                  "SELECT v FROM %s WHERE k = 0 AND ck CONTAINS ELEMENT (city = 'Paris')");
        assertInvalidThrowMessage("CONTAINS ELEMENT restrictions are only supported on regular and static columns, cannot restrict ck",
                                  InvalidRequestException.class,
                                  "SELECT v FROM %s WHERE k = 0 AND ck CONTAINS ELEMENT (city = 'Paris') ALLOW FILTERING");
    }

    @Test
    public void testElementRemainsUsableAsIdentifier()
    {
        // ELEMENT is an unreserved keyword: columns (and UDT fields) named 'element' keep working
        String type = createType("CREATE TYPE %s (element text, other int)");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, element text, others list<frozen<" + type + ">>)");

        execute("INSERT INTO %s (k, element, others) VALUES (1, 'v', [{element: 'e', other: 7}])");

        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE element = 'v' ALLOW FILTERING"), row(1));
        assertRowsIgnoringOrder(execute("SELECT element FROM %s WHERE k = 1"), row("v"));
        // 'element' as a field name inside a CONTAINS ELEMENT group
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE others CONTAINS ELEMENT (element = 'e' AND other = 7) ALLOW FILTERING"), row(1));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE others CONTAINS ELEMENT (element = 'x') ALLOW FILTERING"));
    }

    @Test
    public void testBindMarkers()
    {
        String type = createPersonType();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, people list<frozen<" + type + ">>)");
        createPathIndexes("values(people).city", "values(people).age");

        execute("INSERT INTO %s (k, people) VALUES (1, [" + person("Paris", "75001", 30) + "])");
        execute("INSERT INTO %s (k, people) VALUES (2, [" + person("Paris", "11111", 20) + ", " + person("Lyon", "75001", 40) + "])");

        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = ? AND age >= ?)", "Paris", 25),
                                row(1));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = ? AND age >= ?)", "Lyon", 25),
                                row(2));
    }

    @Test
    public void testRandomizedAgainstClientSideEvaluation()
    {
        long seed = System.nanoTime();
        Random random = new Random(seed);

        String[] cities = { "Paris", "Lyon", "Nice" };
        String[] zips = { "111", "222", "333" };

        createPeopleTable("list<frozen<%s>>");
        createPathIndexes("values(people).city", "values(people).zip", "values(people).age");

        int rows = 60;
        // rowElements[k] = list of {city, zip, age} triples
        List<List<Object[]>> rowElements = new ArrayList<>();
        for (int k = 0; k < rows; k++)
        {
            int elementCount = random.nextInt(4); // 0..3 elements
            List<Object[]> elements = new ArrayList<>();
            List<String> literals = new ArrayList<>();
            for (int i = 0; i < elementCount; i++)
            {
                String city = cities[random.nextInt(cities.length)];
                String zip = zips[random.nextInt(zips.length)];
                int age = random.nextInt(50);
                elements.add(new Object[]{ city, zip, age });
                literals.add(person(city, zip, age));
            }
            rowElements.add(elements);
            execute("INSERT INTO %s (k, people) VALUES (" + k + ", " + listLiteral(literals) + ')');

            if (k == rows / 3)
                flush();
            if (k == 2 * rows / 3)
            {
                flush();
                compact();
            }
        }
        flush();

        for (int q = 0; q < 40; q++)
        {
            String city = cities[random.nextInt(cities.length)];
            String zip = zips[random.nextInt(zips.length)];
            int minAge = random.nextInt(50);
            boolean includeZip = random.nextBoolean();

            String group = includeZip
                           ? String.format("city = '%s' AND zip = '%s' AND age >= %d", city, zip, minAge)
                           : String.format("city = '%s' AND age >= %d", city, minAge);

            Set<Integer> expected = new HashSet<>();
            for (int k = 0; k < rows; k++)
                for (Object[] element : rowElements.get(k))
                    if (element[0].equals(city)
                        && (!includeZip || element[1].equals(zip))
                        && (Integer) element[2] >= minAge)
                        expected.add(k);

            for (String filtering : new String[]{ "", " ALLOW FILTERING" })
            {
                Set<Integer> actual = new HashSet<>();
                for (UntypedResultSet.Row resultRow : execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (" + group + ')' + filtering))
                    actual.add(resultRow.getInt("k"));

                assertEquals(String.format("Mismatch for seed %d, query group '%s'%s", seed, group, filtering),
                             expected, actual);
            }
        }
    }
}
