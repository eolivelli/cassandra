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
package org.apache.cassandra.db;

import java.io.IOException;

import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.exceptions.TableNotFoundException;
import org.apache.cassandra.exceptions.UnknownTableException;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.index.StubIndex;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.SchemaProvider;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Requests that have the metadata of a table that is dropped while they run.
 */
public class DroppedTableTest extends CQLTester
{
    @Test
    public void testStoreOfADroppedTable()
    {
        TableMetadata table = createAndDrop();
        assertNotFound(() -> Keyspace.openAndGetStore(table), table);
        assertNotFound(() -> IndexRegistry.obtain(table), table);
        assertNotFound(() -> ColumnFamilyStore.metricsFor(table.id), table);
        assertThat(ColumnFamilyStore.metricsForIfPresent(table.id)).isNull();
    }

    @Test
    public void testReasonOnAReplica()
    {
        TableMetadata table = createAndDrop();
        assertThatThrownBy(() -> Keyspace.openAndGetStore(table))
            .satisfies(e -> assertThat(RequestFailureReason.forException(e))
                                .isEqualTo(RequestFailureReason.UNKNOWN_TABLE));
    }

    @Test
    public void testExecuteAfterTheDrop()
    {
        createIndexedTable();
        TableMetadata table = currentTableMetadata();
        SelectStatement select = select("SELECT * FROM %s WHERE expr(%s, 'x')");
        drop();
        assertNotFound(() -> select.getQuery(QueryOptions.DEFAULT, FBUtilities.nowInSeconds()), table);
    }

    /**
     * A replica reads the metadata of the table from the schema, and the table is dropped before the replica gets its
     * indexes.
     */
    @Test
    public void testDeserializeDuringTheDrop() throws IOException
    {
        createIndexedTable();
        TableMetadata table = currentTableMetadata();
        ReadQuery byIndex = select("SELECT * FROM %s WHERE expr(%s, 'x')").getQuery(QueryOptions.DEFAULT, 0);
        ReadQuery filtering = select("SELECT * FROM %s WHERE v = 1 ALLOW FILTERING").getQuery(QueryOptions.DEFAULT, 0);
        drop();

        SchemaProvider schema = mock(SchemaProvider.class);
        when(schema.getExistingTableMetadata(table.id)).thenReturn(table);
        ReadCommand.Serializer serializer = new ReadCommand.Serializer(schema);
        for (ReadQuery query : new ReadQuery[]{ byIndex, filtering })
        {
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                serializer.serialize((ReadCommand) query, out, MessagingService.current_version);
                DataInputBuffer in = new DataInputBuffer(out.toByteArray());
                assertThatThrownBy(() -> serializer.deserialize(in, MessagingService.current_version))
                    .isInstanceOfSatisfying(UnknownTableException.class, e -> assertThat(e.id).isEqualTo(table.id));
            }
        }
    }

    private void createIndexedTable()
    {
        createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c))");
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(v) USING '%s'",
                                  indexName(), StubIndex.class.getName()));
        execute("INSERT INTO %s (k, c, v) VALUES (0, 0, 1)");
    }

    private TableMetadata createAndDrop()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        TableMetadata table = currentTableMetadata();
        drop();
        return table;
    }

    private void drop()
    {
        dropTable("DROP TABLE %s");
    }

    private String indexName()
    {
        return currentTable() + "_idx";
    }

    private String format(String query)
    {
        return String.format(query, KEYSPACE + '.' + currentTable(), indexName());
    }

    private SelectStatement select(String query)
    {
        return (SelectStatement) QueryProcessor.parseStatement(format(query), ClientState.forInternalCalls());
    }

    private static void assertNotFound(ThrowingCallable request, TableMetadata table)
    {
        assertThatThrownBy(request).isInstanceOfSatisfying(TableNotFoundException.class,
                                                           e -> assertThat(e.id).isEqualTo(table.id));
    }
}
