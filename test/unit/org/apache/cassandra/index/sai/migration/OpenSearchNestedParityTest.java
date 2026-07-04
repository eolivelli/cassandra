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

package org.apache.cassandra.index.sai.migration;

import org.junit.Test;

/**
 * OpenSearch → Cassandra migration parity: nested data (MIGRATION.md § Nested data). Each test loads the
 * documented corpus into BOTH a real OpenSearch (Docker) index and a Cassandra table (UDT columns + SAI path
 * indexes), runs the documented OpenSearch query and the documented CQL query, and asserts both return exactly
 * the documented ids.
 *
 * <p>The flagship case is {@link #testNestedSameElement}: OpenSearch {@code nested}-mapped fields and Cassandra
 * {@code CONTAINS ELEMENT (...)} both enforce same-element semantics (the cross-element trap document must NOT
 * match), while OpenSearch {@code object}-mapped fields and Cassandra's two independent single-predicate
 * {@code CONTAINS ELEMENT} groups both exhibit the classic flattened cross-element false positive.
 *
 * <p>Requires a local Docker daemon with the {@value OpenSearchFixture#IMAGE} image present.
 * Run with {@code ant test -Dtest.name=OpenSearchNestedParityTest}.
 */
public class OpenSearchNestedParityTest extends OpenSearchParityTester
{
    /** Counter for explicit index names (CQLTester's generated-name prediction doesn't understand path targets). */
    private static int indexCounter = 0;

    private void createPathIndexes(String... targets)
    {
        for (String target : targets)
            createIndex(String.format("CREATE CUSTOM INDEX parity_nested_idx_%d ON %%s(%s) USING 'StorageAttachedIndex'",
                                      indexCounter++, target));
    }

    // ------------------------------------------------------------------------------------------------
    // Corpus D — contacts: one single-valued object per document (mirrored verbatim in MIGRATION.md)
    // ------------------------------------------------------------------------------------------------

    private static final String CONTACTS_MAPPING =
        "{ \"settings\": { \"number_of_shards\": 1 }," +
        "  \"mappings\": { \"properties\": { \"address\": { \"properties\": {" +
        "    \"city\": { \"type\": \"keyword\" }, \"zip\": { \"type\": \"keyword\" }," +
        "    \"geo\": { \"properties\": { \"lat\": { \"type\": \"double\" } } } } } } } }";

    /** {city, zip, lat} per document; _id/id = position + 1. */
    private static final String[][] CONTACTS =
    {
      { "Paris",  "75001", "48.85" },
      { "Paris",  "75002", "48.87" },
      { "London", "SW1A",  "51.5"  },
      { "Lyon",   "69001", "45.76" }
    };

    private void loadContacts(String osIndex) throws Throwable
    {
        opensearch.deleteIndex(osIndex);
        opensearch.createIndex(osIndex, CONTACTS_MAPPING);

        String geoType = createType("CREATE TYPE %s (lat double, lon double)");
        String addressType = createType("CREATE TYPE %s (city text, zip text, geo frozen<" + geoType + ">)");
        createTable("CREATE TABLE %s (id int PRIMARY KEY, addr " + addressType + ')'); // non-frozen UDT column
        createPathIndexes("addr.city", "addr.geo.lat");

        for (int i = 0; i < CONTACTS.length; i++)
        {
            String[] c = CONTACTS[i];
            opensearch.indexDoc(osIndex, Integer.toString(i + 1),
                                String.format("{ \"address\": { \"city\": \"%s\", \"zip\": \"%s\", \"geo\": { \"lat\": %s } } }",
                                              c[0], c[1], c[2]));
            execute(String.format("INSERT INTO %%s (id, addr) VALUES (?, {city: '%s', zip: '%s', geo: {lat: %s}})",
                                  c[0], c[1], c[2]),
                    i + 1);
        }
    }

    // ------------------------------------------------------------------------------------------------
    // Corpus E — families: a LIST of sub-documents per document (mirrored verbatim in MIGRATION.md).
    // The OpenSearch index maps the same values twice: 'people' as nested, 'people_obj' as object, so the
    // nested-vs-object contrast runs on identical data.
    // ------------------------------------------------------------------------------------------------

    private static final String FAMILIES_MAPPING =
        "{ \"settings\": { \"number_of_shards\": 1 }," +
        "  \"mappings\": { \"properties\": {" +
        "    \"people\": { \"type\": \"nested\", \"properties\": {" +
        "      \"city\": { \"type\": \"keyword\" }, \"zip\": { \"type\": \"keyword\" }, \"age\": { \"type\": \"integer\" } } }," +
        "    \"people_obj\": { \"properties\": {" +
        "      \"city\": { \"type\": \"keyword\" }, \"zip\": { \"type\": \"keyword\" }, \"age\": { \"type\": \"integer\" } } } } } }";

    /** Per document: a list of {city, zip, age} elements; _id/id = position + 1. Doc 2 is the cross-element trap. */
    private static final String[][][] FAMILIES =
    {
      { { "Paris", "75001", "30" } },
      { { "Paris", "11111", "25" }, { "Lyon",   "75001", "40" } },
      { { "Paris", "75002", "35" }, { "London", "SW1A",  "20" } }
    };

    private void loadFamilies(String osIndex) throws Throwable
    {
        opensearch.deleteIndex(osIndex);
        opensearch.createIndex(osIndex, FAMILIES_MAPPING);

        String personType = createType("CREATE TYPE %s (city text, zip text, age int)");
        createTable("CREATE TABLE %s (id int PRIMARY KEY, people list<frozen<" + personType + ">>)");
        createPathIndexes("values(people).city", "values(people).zip", "values(people).age");

        for (int i = 0; i < FAMILIES.length; i++)
        {
            StringBuilder osElements = new StringBuilder();
            StringBuilder cqlElements = new StringBuilder();
            for (String[] p : FAMILIES[i])
            {
                if (osElements.length() > 0)
                {
                    osElements.append(", ");
                    cqlElements.append(", ");
                }
                osElements.append(String.format("{ \"city\": \"%s\", \"zip\": \"%s\", \"age\": %s }", p[0], p[1], p[2]));
                cqlElements.append(String.format("{city: '%s', zip: '%s', age: %s}", p[0], p[1], p[2]));
            }
            opensearch.indexDoc(osIndex, Integer.toString(i + 1),
                                String.format("{ \"people\": [%s], \"people_obj\": [%s] }", osElements, osElements));
            execute("INSERT INTO %s (id, people) VALUES (?, [" + cqlElements + "])", i + 1);
        }
    }

    /** An OpenSearch {@code nested} query on {@code people} whose inner query is a bool must of the given clauses. */
    private static String nestedQuery(String... mustClauses)
    {
        return "{ \"query\": { \"nested\": { \"path\": \"people\", \"query\": { \"bool\": { \"must\": [" +
               String.join(", ", mustClauses) + "] } } } } }";
    }

    // ------------------------------------------------------------------------------------------------
    // MIGRATION.md § Object fields as UDTs
    // ------------------------------------------------------------------------------------------------

    @Test
    public void testObjectFieldQueries() throws Throwable
    {
        String index = "parity_contacts_object";
        loadContacts(index);

        beforeAndAfterFlush(() -> {
            // term on a dotted object path <-> equality on a UDT field path
            assertParity(ids("1", "2"),
                         opensearch.searchIds(index, "{ \"query\": { \"term\": { \"address.city\": \"Paris\" } } }"),
                         execute("SELECT id FROM %s WHERE addr.city = 'Paris'"), "id");
            // range on a doubly-nested numeric path <-> range on a nested UDT field path
            assertParity(ids("1", "2", "3"),
                         opensearch.searchIds(index, "{ \"query\": { \"range\": { \"address.geo.lat\": { \"gte\": 48 } } } }"),
                         execute("SELECT id FROM %s WHERE addr.geo.lat >= 48.0"), "id");
            // prefix on a dotted object path <-> LIKE on a UDT field path
            assertParity(ids("1", "2"),
                         opensearch.searchIds(index, "{ \"query\": { \"prefix\": { \"address.city\": \"P\" } } }"),
                         execute("SELECT id FROM %s WHERE addr.city LIKE 'P%%'"), "id");
        });
    }

    // ------------------------------------------------------------------------------------------------
    // MIGRATION.md § Nested fields: same-element matching (and the object-mapping trap)
    // ------------------------------------------------------------------------------------------------

    @Test
    public void testNestedSameElement() throws Throwable
    {
        String index = "parity_families_nested";
        loadFamilies(index);

        beforeAndAfterFlush(() -> {
            // nested same-element AND <-> CONTAINS ELEMENT (...): only doc 1 has ONE person that is both
            // Paris and 75001; doc 2 (the trap) has Paris and 75001 in DIFFERENT elements and must not match
            assertParity(ids("1"),
                         opensearch.searchIds(index, nestedQuery("{ \"term\": { \"people.city\": \"Paris\" } }",
                                                                 "{ \"term\": { \"people.zip\": \"75001\" } }")),
                         execute("SELECT id FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND zip = '75001')"), "id");

            // the trap doc's actual same-element combinations DO match on both sides
            assertParity(ids("2"),
                         opensearch.searchIds(index, nestedQuery("{ \"term\": { \"people.city\": \"Paris\" } }",
                                                                 "{ \"term\": { \"people.zip\": \"11111\" } }")),
                         execute("SELECT id FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND zip = '11111')"), "id");
            assertParity(ids("2"),
                         opensearch.searchIds(index, nestedQuery("{ \"term\": { \"people.city\": \"Lyon\" } }",
                                                                 "{ \"term\": { \"people.zip\": \"75001\" } }")),
                         execute("SELECT id FROM %s WHERE people CONTAINS ELEMENT (city = 'Lyon' AND zip = '75001')"), "id");

            // THE CONTRAST: the same data under an OBJECT mapping flattens elements, so the bool must on the
            // dotted fields wrongly matches the trap doc too. Cassandra's row-level equivalent is two independent
            // single-predicate CONTAINS ELEMENT groups: same (deliberate) cross-element match.
            assertParity(ids("1", "2"),
                         opensearch.searchIds(index,
                                              "{ \"query\": { \"bool\": { \"must\": [" +
                                              "{ \"term\": { \"people_obj.city\": \"Paris\" } }," +
                                              "{ \"term\": { \"people_obj.zip\": \"75001\" } } ] } } }"),
                         execute("SELECT id FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris') " +
                                 "AND people CONTAINS ELEMENT (zip = '75001')"), "id");
        });
    }

    // ------------------------------------------------------------------------------------------------
    // MIGRATION.md § Nested fields: numeric per-element ranges
    // ------------------------------------------------------------------------------------------------

    @Test
    public void testNestedNumericRange() throws Throwable
    {
        String index = "parity_families_range";
        loadFamilies(index);

        beforeAndAfterFlush(() -> {
            // term + range inside the nested query <-> equality + slice inside the CONTAINS ELEMENT group
            assertParity(ids("1", "3"),
                         opensearch.searchIds(index, nestedQuery("{ \"term\": { \"people.city\": \"Paris\" } }",
                                                                 "{ \"range\": { \"people.age\": { \"gte\": 30 } } }")),
                         execute("SELECT id FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND age >= 30)"), "id");

            // cross-element numeric trap: doc 2 has Paris (age 25) and age 40 (Lyon) in different elements
            assertParity(ids(),
                         opensearch.searchIds(index, nestedQuery("{ \"term\": { \"people.city\": \"Paris\" } }",
                                                                 "{ \"range\": { \"people.age\": { \"gte\": 40 } } }")),
                         execute("SELECT id FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris' AND age >= 40)"), "id");

            // numeric-only element predicate
            assertParity(ids("2"),
                         opensearch.searchIds(index, nestedQuery("{ \"range\": { \"people.age\": { \"gte\": 40 } } }")),
                         execute("SELECT id FROM %s WHERE people CONTAINS ELEMENT (age >= 40)"), "id");
        });
    }
}
