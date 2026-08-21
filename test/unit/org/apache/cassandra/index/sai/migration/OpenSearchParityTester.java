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

import java.util.Set;
import java.util.TreeSet;

import org.junit.Assume;
import org.junit.BeforeClass;

import org.testcontainers.DockerClientFactory;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.index.sai.SAITester;

import static org.junit.Assert.assertEquals;

/**
 * Base class for OpenSearch → Cassandra migration parity tests (see {@code docs/sai-parity/MIGRATION.md}):
 * every test runs the same logical query against a real OpenSearch (Docker, via {@link OpenSearchFixture})
 * and against in-JVM Cassandra with SAI indexes (via {@link SAITester}), and asserts equivalent results.
 *
 * <p>Results are compared by document identity: OpenSearch {@code _id} strings vs the CQL primary-key column
 * rendered as a string, order-insensitive unless a test is explicitly about ordering.
 */
public abstract class OpenSearchParityTester extends SAITester
{
    protected static OpenSearchFixture opensearch;

    @BeforeClass
    public static void startOpenSearchFixture()
    {
        // Skip (not fail) the parity suites where no Docker daemon is available: they are part of the default
        // unit-test sweep, and without this guard OpenSearchFixture.instance() would error every test method
        // of every parity class on Dockerless machines/CI (review round 2, M16).
        Assume.assumeTrue("An available Docker daemon is required for the OpenSearch parity tests",
                          DockerClientFactory.instance().isDockerAvailable());
        opensearch = OpenSearchFixture.instance();
    }

    /** The primary-key values of {@code rows} (an int column named {@code column}) as sorted strings. */
    protected static Set<String> rowIds(UntypedResultSet rows, String column)
    {
        Set<String> ids = new TreeSet<>();
        for (UntypedResultSet.Row row : rows)
            ids.add(Integer.toString(row.getInt(column)));
        return ids;
    }

    /** Asserts the OpenSearch hits and the CQL rows (keyed by int column {@code idColumn}) identify the same docs. */
    protected static void assertSameIds(Set<String> osHits, UntypedResultSet cqlRows, String idColumn)
    {
        assertEquals("OpenSearch hits vs CQL rows", osHits, rowIds(cqlRows, idColumn));
    }

    /**
     * Asserts that the OpenSearch hits equal the literal result documented in MIGRATION.md, and that the CQL
     * rows (keyed by int column {@code idColumn}) match them — i.e. both engines return exactly {@code documented}.
     */
    protected static void assertParity(Set<String> documented, Set<String> osHits, UntypedResultSet cqlRows, String idColumn)
    {
        assertEquals("OpenSearch hits vs documented result", documented, osHits);
        assertEquals("CQL rows vs documented result", documented, rowIds(cqlRows, idColumn));
    }

    protected static Set<String> ids(String... ids)
    {
        return new TreeSet<>(Set.of(ids));
    }
}
