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

package org.apache.cassandra.perfparity;

import java.util.HashSet;
import java.util.Set;

import org.junit.Test;

import org.apache.cassandra.perfparity.datagen.DataGenerator;
import org.apache.cassandra.perfparity.workload.Workload;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

public class DataGeneratorTest
{
    @Test
    public void testSameSeedSameRows()
    {
        for (String name : new String[]{ "text", "nested", "aggregation" })
        {
            Workload a = Workload.create(name, new DataGenerator(42), false);
            Workload b = Workload.create(name, new DataGenerator(42), false);
            for (long id = 0; id < 500; id++)
            {
                assertEquals(a.cassandraInsert(id), b.cassandraInsert(id));
                assertEquals(a.openSearchDoc(id), b.openSearchDoc(id));
            }
        }
    }

    @Test
    public void testDifferentSeedDifferentRows()
    {
        Workload a = Workload.create("text", new DataGenerator(42), false);
        Workload b = Workload.create("text", new DataGenerator(43), false);
        int differing = 0;
        for (long id = 0; id < 100; id++)
            if (!a.cassandraInsert(id).equals(b.cassandraInsert(id)))
                differing++;
        assertTrue("expected most rows to differ across seeds, got " + differing, differing > 90);
    }

    @Test
    public void testVocabularySelectivity()
    {
        // a rare token matches ~rows/VOCAB rows: with 10k rows expect ~10 hits per slot, never a table scan
        DataGenerator gen = new DataGenerator(42);
        int rows = 10_000;
        int[] tagCounts = new int[DataGenerator.VOCAB];
        for (long id = 0; id < rows; id++)
            tagCounts[gen.tag(id)]++;
        int max = 0;
        for (int c : tagCounts)
            max = Math.max(max, c);
        // uniform expectation 10; allow generous slack but prove selectivity (max slot far below 1% of rows)
        assertTrue("max tag frequency " + max + " should stay below 1% of rows", max < rows / 100);
    }

    @Test
    public void testTokensAreDistinctAndStable()
    {
        Set<String> tokens = new HashSet<>();
        for (int k = 0; k < DataGenerator.VOCAB; k++)
        {
            String token = DataGenerator.token(k);
            assertEquals(6, token.length());
            assertTrue(tokens.add(token));
            assertEquals(token, DataGenerator.token(k)); // stable
        }
    }

    @Test
    public void testGeneratedValuesAreCqlAndJsonSafe()
    {
        // literals are embedded unescaped in CQL and JSON: they must never contain quotes or backslashes
        for (String name : new String[]{ "text", "nested", "aggregation" })
        {
            Workload w = Workload.create(name, new DataGenerator(7), false);
            for (long id = 0; id < 200; id++)
            {
                String doc = w.openSearchDoc(id);
                assertNotEquals(-1, doc.indexOf('{'));
                assertTrue(doc, doc.chars().noneMatch(c -> c == '\\'));
                // CQL literal: no stray single quotes beyond the delimiters — cheap proxy: parse-ability of pairs
                String cql = w.cassandraInsert(id);
                long quotes = cql.chars().filter(c -> c == '\'').count();
                assertEquals("unbalanced quotes in " + cql, 0, quotes % 2);
            }
        }
    }
}
