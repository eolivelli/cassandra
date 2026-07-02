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

import org.junit.Test;

import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.SAITester;

import static org.junit.Assert.assertEquals;

/**
 * Tests for SAI indexes on field paths into collections of frozen UDTs ({@code values(col).field}, stage N2 of
 * the nested-data workstream, opensearch-catchup W2-T7/T8): per-element field extraction on the write path and
 * CONTAINS-style matching on the query path (via single-predicate {@code CONTAINS ELEMENT} groups).
 */
public class CollectionUdtPathIndexTest extends SAITester
{
    private static int indexCounter = 0;

    private String createPersonType()
    {
        return createType("CREATE TYPE %s (city text, zip text, age int)");
    }

    private String createPathIndex(String target)
    {
        return createIndex(String.format("CREATE CUSTOM INDEX coll_path_idx_%d ON %%s(%s) USING 'StorageAttachedIndex'", indexCounter++, target));
    }

    private static String person(String city, String zip, int age)
    {
        return String.format("{city: '%s', zip: '%s', age: %d}", city, zip, age);
    }

    @Test
    public void testListPerElementExtraction()
    {
        String type = createPersonType();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, people list<frozen<" + type + ">>)");
        createPathIndex("values(people).city");
        createPathIndex("values(people).age");

        execute("INSERT INTO %s (k, people) VALUES (1, [" + person("Paris", "75001", 30) + ", " + person("Lyon", "69001", 40) + "])");
        execute("INSERT INTO %s (k, people) VALUES (2, [" + person("Paris", "75002", 20) + "])");
        execute("INSERT INTO %s (k, people) VALUES (3, [" + person("Nice", "06000", 50) + "])");
        execute("INSERT INTO %s (k, people) VALUES (4, [])");
        execute("INSERT INTO %s (k) VALUES (5)");

        // memtable, flushed, compacted
        for (int i = 0; i < 3; i++)
        {
            // EQ on a text field of any element, CONTAINS-like matching, no ALLOW FILTERING needed
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris')"),
                                    row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Lyon')"),
                                    row(1));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Berlin')"));

            // numeric ranges over per-element values
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (age >= 40)"),
                                    row(1), row(3));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (age > 20 AND age < 45)"),
                                    row(1));

            if (i == 0)
                flush();
            else if (i == 1)
                compact();
        }
    }

    @Test
    public void testMapValuesPerElementExtraction()
    {
        String type = createPersonType();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, people map<text, frozen<" + type + ">>)");
        createPathIndex("values(people).city");

        execute("INSERT INTO %s (k, people) VALUES (1, {'a': " + person("Paris", "75001", 30) + ", 'b': " + person("Lyon", "69001", 40) + "})");
        execute("INSERT INTO %s (k, people) VALUES (2, {'a': " + person("Nice", "06000", 50) + "})");

        for (int i = 0; i < 3; i++)
        {
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris')"), row(1));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Nice')"), row(2));
            if (i == 0)
                flush();
            else if (i == 1)
                compact();
        }

        // per-key element overwrite: the map value for 'a' in row 1 changes city
        execute("UPDATE %s SET people['a'] = " + person("Marseille", "13001", 35) + " WHERE k = 1");
        for (int i = 0; i < 3; i++)
        {
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris')"));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Marseille')"), row(1));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Lyon')"), row(1));
            if (i == 0)
                flush();
            else if (i == 1)
                compact();
        }
    }

    @Test
    public void testSetPerElementExtraction()
    {
        String type = createPersonType();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, people set<frozen<" + type + ">>)");
        createPathIndex("values(people).zip");

        execute("INSERT INTO %s (k, people) VALUES (1, {" + person("Paris", "75001", 30) + ", " + person("Lyon", "69001", 40) + "})");
        execute("INSERT INTO %s (k, people) VALUES (2, {" + person("Paris", "75002", 20) + "})");

        for (int i = 0; i < 3; i++)
        {
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (zip = '75001')"), row(1));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (zip = '75002')"), row(2));
            if (i == 0)
                flush();
            else if (i == 1)
                compact();
        }

        // element addition and removal across flushes
        execute("UPDATE %s SET people = people + {" + person("Nantes", "44000", 22) + "} WHERE k = 2");
        flush();
        execute("UPDATE %s SET people = people - {" + person("Paris", "75002", 20) + "} WHERE k = 2");

        for (int i = 0; i < 3; i++)
        {
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (zip = '44000')"), row(2));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (zip = '75002')"));
            if (i == 0)
                flush();
            else if (i == 1)
                compact();
        }
    }

    @Test
    public void testCollectionReplacement()
    {
        String type = createPersonType();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, people list<frozen<" + type + ">>)");
        createPathIndex("values(people).city");

        execute("INSERT INTO %s (k, people) VALUES (1, [" + person("Paris", "75001", 30) + "])");
        flush();

        // replacing the whole list shadows the old elements with a collection range tombstone
        execute("INSERT INTO %s (k, people) VALUES (1, [" + person("Berlin", "10115", 50) + "])");

        for (int i = 0; i < 3; i++)
        {
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Paris')"));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE people CONTAINS ELEMENT (city = 'Berlin')"), row(1));
            if (i == 0)
                flush();
            else if (i == 1)
                compact();
        }
    }

    @Test
    public void testDdlValidationAndMetadata()
    {
        String type = createPersonType();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, people list<frozen<" + type + ">>)");

        // stored target string round-trips the canonical values() form
        String index = createPathIndex("values(people).city");
        assertEquals("values(people).city", indexMetadata(index).options.get(IndexTarget.TARGET_OPTION_NAME));

        // two different paths on the same column are distinct indexes; the same path twice is a duplicate
        createPathIndex("values(people).zip");
        assertInvalidThrowMessage("is a duplicate of existing index",
                                  InvalidRequestException.class,
                                  "CREATE CUSTOM INDEX ON %s(values(people).city) USING 'StorageAttachedIndex'");

        // unknown field
        assertInvalidThrowMessage("Unknown field 'country'",
                                  InvalidRequestException.class,
                                  "CREATE CUSTOM INDEX ON %s(values(people).country) USING 'StorageAttachedIndex'");

        // analyzers are not supported on collection path targets yet
        assertInvalidThrowMessage("Analyzed indexes are not supported on collection field path targets",
                                  InvalidRequestException.class,
                                  "CREATE CUSTOM INDEX ON %s(values(people).city) USING 'StorageAttachedIndex' " +
                                  "WITH OPTIONS = {'index_analyzer': 'standard'}");
    }

    private org.apache.cassandra.schema.IndexMetadata indexMetadata(String indexName)
    {
        return currentTableMetadata().indexes
                                     .get(indexName)
                                     .orElseThrow(() -> new AssertionError("Index " + indexName + " not found"));
    }
}
