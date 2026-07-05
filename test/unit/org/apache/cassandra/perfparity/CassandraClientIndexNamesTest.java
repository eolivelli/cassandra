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

import java.util.Arrays;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.perfparity.datagen.DataGenerator;
import org.apache.cassandra.perfparity.engine.CassandraClient;
import org.apache.cassandra.perfparity.workload.Workload;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * {@link CassandraClient#indexNames} feeds {@code setupSchema}'s wait-until-built poll: it must extract
 * exactly the index names a workload's DDL creates (an under-extraction would let a run start while an
 * ASYNC initial index build is still in flight and silently measure the fallback path — the FU-6b review
 * finding). Pure string parsing, so these tests need no running engine.
 */
public class CassandraClientIndexNamesTest
{
    @Test
    public void testExtractionShapes()
    {
        assertEquals(Arrays.asList("idx_a"),
                     CassandraClient.indexNames(Arrays.asList(
                         "CREATE CUSTOM INDEX IF NOT EXISTS idx_a ON ks.t (v) USING 'StorageAttachedIndex'")));
        // without IF NOT EXISTS
        assertEquals(Arrays.asList("idx_b"),
                     CassandraClient.indexNames(Arrays.asList(
                         "CREATE CUSTOM INDEX idx_b ON ks.t (v) USING 'StorageAttachedIndex'")));
        // case-insensitive keywords; unquoted identifiers are server-side lowercase
        assertEquals(Arrays.asList("mixed_case"),
                     CassandraClient.indexNames(Arrays.asList(
                         "create custom index if not exists Mixed_Case on ks.t (v) using 'StorageAttachedIndex'")));
        // quoted identifiers keep their exact spelling
        assertEquals(Arrays.asList("Quoted_Idx"),
                     CassandraClient.indexNames(Arrays.asList(
                         "CREATE CUSTOM INDEX \"Quoted_Idx\" ON ks.t (v) USING 'StorageAttachedIndex'")));
        // non-index DDL and unnamed indexes contribute nothing (an unnamed index's name is server-generated
        // and unknowable here; perf-parity workloads always name theirs, asserted below)
        assertEquals(Arrays.asList("idx_c"),
                     CassandraClient.indexNames(Arrays.asList(
                         "CREATE TABLE IF NOT EXISTS ks.t (id bigint PRIMARY KEY, v text)",
                         "CREATE CUSTOM INDEX ON ks.t (v) USING 'StorageAttachedIndex'",
                         "CREATE CUSTOM INDEX IF NOT EXISTS idx_c ON ks.t (v) USING 'StorageAttachedIndex'" +
                         " WITH OPTIONS = { 'index_analyzer': '{\"tokenizer\":{\"name\":\"ngram\"}}' }")));
    }

    /** Every real workload's DDL must yield one extracted name per CREATE CUSTOM INDEX statement. */
    @Test
    public void testAllWorkloadsIndexesAreNamedAndExtracted()
    {
        for (String name : new String[]{ "text", "nested", "aggregation" })
        {
            Workload workload = Workload.create(name, new DataGenerator(42), false);
            List<String> ddl = workload.cassandraSchema();
            long indexStatements = ddl.stream().filter(s -> s.toUpperCase().contains("CREATE CUSTOM INDEX")).count();
            List<String> names = CassandraClient.indexNames(ddl);
            assertEquals("workload " + name, indexStatements, names.size());
            assertTrue("workload " + name + " has at least one index", indexStatements > 0);
        }
    }

    @Test
    public void testTextWorkloadNgramSiblingIsWaitedOn()
    {
        Workload text = Workload.create("text", new DataGenerator(42), false);
        assertTrue("the FU-6b ngram sibling must be part of the built-index wait set",
                   CassandraClient.indexNames(text.cassandraSchema()).contains("text_docs_sku_ngram_idx"));
    }
}
