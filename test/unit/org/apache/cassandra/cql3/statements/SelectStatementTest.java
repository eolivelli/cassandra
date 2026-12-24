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

package org.apache.cassandra.cql3.statements;

import java.util.List;

import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLStatement;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.ColumnSpecification;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.index.CustomIndexTest;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;

public class SelectStatementTest
{

    private static final String KEYSPACE = "ks";

    @BeforeClass
    public static void setupClass()
    {
        DatabaseDescriptor.daemonInitialization();
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace(KEYSPACE, KeyspaceParams.simple(1));
    }

    private static SelectStatement parseSelect(String query)
    {
        CQLStatement stmt = QueryProcessor.parseStatement(query).prepare(ClientState.forInternalCalls());
        assert stmt instanceof SelectStatement;
        return (SelectStatement) stmt;
    }

    @Test
    public void testNonsensicalBounds()
    {
        QueryProcessor.executeOnceInternal("CREATE TABLE ks.tbl (k int, c int, v int, primary key (k, c))");
        QueryProcessor.executeOnceInternal("INSERT INTO ks.tbl (k, c, v) VALUES (100, 10, 0)");
        Assert.assertEquals(Slices.NONE, parseSelect("SELECT * FROM ks.tbl WHERE k=100 AND c > 10 AND c <= 10").makeSlices(QueryOptions.DEFAULT));
        Assert.assertEquals(Slices.NONE, parseSelect("SELECT * FROM ks.tbl WHERE k=100 AND c < 10 AND c >= 10").makeSlices(QueryOptions.DEFAULT));
        Assert.assertEquals(Slices.NONE, parseSelect("SELECT * FROM ks.tbl WHERE k=100 AND c < 10 AND c > 10").makeSlices(QueryOptions.DEFAULT));
    }

    /**
     * The columns that the index of a custom expression reads are queried whatever the statement selects, and are
     * not in the result.
     */
    @Test
    public void testColumnsReadByACustomExpressionAreQueried()
    {
        QueryProcessor.executeOnceInternal("CREATE TABLE ks.reading (k int, c int, v int, d int, primary key (k, c))");
        String index = CustomIndexTest.ColumnsReadingIndex.class.getName();
        QueryProcessor.executeOnceInternal("CREATE CUSTOM INDEX reading_index ON ks.reading(v) USING '" + index + '\'');
        TableMetadata table = Schema.instance.getTableMetadata(KEYSPACE, "reading");
        ColumnMetadata d = table.getColumn(ColumnIdentifier.getInterned("d", false));

        String[] queries = { "SELECT c FROM ks.reading WHERE expr(reading_index, 'x')",
                             "SELECT c FROM ks.reading WHERE k = 0 AND expr(reading_index, 'x')",
                             "SELECT DISTINCT k FROM ks.reading WHERE expr(reading_index, 'x')",
                             "SELECT count(*) FROM ks.reading WHERE expr(reading_index, 'x')" };
        String[] results = { "c", "c", "k", "count" };
        for (int i = 0; i < queries.length; i++)
        {
            SelectStatement select = parseSelect(queries[i]);
            Assert.assertTrue(queries[i], select.queriedColumns().queriedColumns().contains(d));
            List<ColumnSpecification> names = select.getResultMetadata().names;
            Assert.assertEquals(queries[i], 1, names.size());
            Assert.assertEquals(queries[i], results[i], names.get(0).name.toString());
        }
    }
}
