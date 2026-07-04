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

package org.apache.cassandra.perfparity.workload;

import java.util.Arrays;
import java.util.List;
import java.util.SplittableRandom;

import org.apache.cassandra.perfparity.datagen.DataGenerator;

/**
 * Nested-data workload. Query shapes are the MIGRATION.md nested-parity pairs:
 * UDT field-path equality / OS term on a dotted object path, UDT field-path range / OS range,
 * and two-field {@code CONTAINS ELEMENT (...)} / OS {@code nested} bool-must (same-element semantics).
 */
final class NestedWorkload extends Workload
{
    private static final String[] NAMES = { "udt-path-eq", "udt-path-range", "contains-element" };

    NestedWorkload(DataGenerator gen)
    {
        super(gen);
    }

    @Override
    public String name()
    {
        return "nested";
    }

    @Override
    public String table()
    {
        return "nested_docs";
    }

    @Override
    public String index()
    {
        return "pp_nested";
    }

    @Override
    public List<String> cassandraSchema()
    {
        return Arrays.asList(
            "CREATE TYPE IF NOT EXISTS " + KEYSPACE + ".pp_address (city text, zip text, lat double)",
            "CREATE TYPE IF NOT EXISTS " + KEYSPACE + ".pp_person (city text, zip text, age int)",
            "CREATE TABLE IF NOT EXISTS " + qualifiedTable() +
            " (id bigint PRIMARY KEY, addr pp_address, people list<frozen<pp_person>>)",
            "CREATE CUSTOM INDEX IF NOT EXISTS nested_docs_addr_city_idx ON " + qualifiedTable() + " (addr.city) USING 'StorageAttachedIndex'",
            "CREATE CUSTOM INDEX IF NOT EXISTS nested_docs_addr_lat_idx ON " + qualifiedTable() + " (addr.lat) USING 'StorageAttachedIndex'",
            "CREATE CUSTOM INDEX IF NOT EXISTS nested_docs_people_city_idx ON " + qualifiedTable() + " (values(people).city) USING 'StorageAttachedIndex'",
            "CREATE CUSTOM INDEX IF NOT EXISTS nested_docs_people_age_idx ON " + qualifiedTable() + " (values(people).age) USING 'StorageAttachedIndex'");
    }

    @Override
    public String openSearchIndexJson()
    {
        return "{ \"settings\": { \"number_of_shards\": 1 }," +
               " \"mappings\": { \"properties\": {" +
               " \"address\": { \"properties\": {" +
               " \"city\": { \"type\": \"keyword\" }, \"zip\": { \"type\": \"keyword\" }, \"lat\": { \"type\": \"double\" } } }," +
               " \"people\": { \"type\": \"nested\", \"properties\": {" +
               " \"city\": { \"type\": \"keyword\" }, \"zip\": { \"type\": \"keyword\" }, \"age\": { \"type\": \"integer\" } } } } } }";
    }

    @Override
    public String cassandraInsert(long id)
    {
        StringBuilder people = new StringBuilder("[");
        for (int e = 0; e < DataGenerator.PEOPLE_PER_ROW; e++)
        {
            if (e > 0)
                people.append(", ");
            people.append(String.format("{ city: '%s', zip: '%s', age: %d }",
                                        gen.personCity(id, e), gen.personZip(id, e), gen.personAge(id, e)));
        }
        people.append(']');
        return String.format("INSERT INTO %s (id, addr, people) VALUES (%d, { city: '%s', zip: '%s', lat: %s }, %s)",
                             qualifiedTable(), id, gen.city(id), gen.zip(id), gen.lat(id), people);
    }

    @Override
    public String openSearchDoc(long id)
    {
        StringBuilder people = new StringBuilder("[");
        for (int e = 0; e < DataGenerator.PEOPLE_PER_ROW; e++)
        {
            if (e > 0)
                people.append(", ");
            people.append(String.format("{ \"city\": \"%s\", \"zip\": \"%s\", \"age\": %d }",
                                        gen.personCity(id, e), gen.personZip(id, e), gen.personAge(id, e)));
        }
        people.append(']');
        return String.format("{ \"address\": { \"city\": \"%s\", \"zip\": \"%s\", \"lat\": %s }, \"people\": %s }",
                             gen.city(id), gen.zip(id), gen.lat(id), people);
    }

    @Override
    public int searchCount()
    {
        return NAMES.length;
    }

    @Override
    public String searchName(int i)
    {
        return NAMES[i];
    }

    @Override
    public String cassandraSearch(int i, SplittableRandom rnd)
    {
        String select = "SELECT id FROM " + qualifiedTable() + " WHERE ";
        switch (i)
        {
            case 0:
                return select + String.format("addr.city = 'city%d' LIMIT %d", city(rnd), SEARCH_LIMIT);
            case 1:
            {
                double lo = latSliceStart(rnd);
                return select + String.format("addr.lat >= %s AND addr.lat < %s LIMIT %d", lo, lo + 1.8, SEARCH_LIMIT);
            }
            case 2:
                return select + String.format("people CONTAINS ELEMENT (city = 'city%d' AND age >= 40) LIMIT %d",
                                              city(rnd), SEARCH_LIMIT);
            default:
                throw new IllegalArgumentException("bad search index " + i);
        }
    }

    @Override
    public String openSearchSearch(int i, SplittableRandom rnd)
    {
        String head = "{ \"size\": " + SEARCH_LIMIT + ", \"_source\": false, \"query\": ";
        switch (i)
        {
            case 0:
                return head + String.format("{ \"term\": { \"address.city\": \"city%d\" } } }", city(rnd));
            case 1:
            {
                double lo = latSliceStart(rnd);
                return head + String.format("{ \"range\": { \"address.lat\": { \"gte\": %s, \"lt\": %s } } } }", lo, lo + 1.8);
            }
            case 2:
                return head + String.format("{ \"nested\": { \"path\": \"people\", \"query\": { \"bool\": { \"must\": [" +
                                            " { \"term\": { \"people.city\": \"city%d\" } }," +
                                            " { \"range\": { \"people.age\": { \"gte\": 40 } } } ] } } } } }",
                                            city(rnd));
            default:
                throw new IllegalArgumentException("bad search index " + i);
        }
    }

    private static int city(SplittableRandom rnd)
    {
        return rnd.nextInt(DataGenerator.CITIES);
    }

    /** a 1%-wide lat slice start, multiple of 0.01 in [0, 178.2) */
    private static double latSliceStart(SplittableRandom rnd)
    {
        return rnd.nextInt(DataGenerator.LAT_BUCKETS - 180) / 100.0;
    }
}
