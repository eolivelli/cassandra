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

package org.apache.cassandra.index;

import java.util.List;

import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import com.datastax.driver.core.Row;
import com.datastax.driver.core.SimpleStatement;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.PartitionRangeReadQuery;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.transport.Dispatcher;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Statements that select only {@code json_index_count}: the index of their custom expression gives the result, and
 * no row is read. The count of the test index is the length of the expression.
 */
public class IndexCountTest extends CQLTester
{
    private static final String NOT_ALONE = "can only be the whole selection of a SELECT";

    private String indexName;

    @BeforeClass
    public static void setUpNetwork()
    {
        requireNetwork();
    }

    @Before
    public void createTableAndIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, c text, d text, n bigint)");
        indexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'",
                                              CountingIndex.class.getName()));
        execute("INSERT INTO %s (k, c, d) VALUES (1, 'x', 'y')");
        CountingIndex.consistency = null;
        CountingIndex.reads = 0;
    }

    private String where(String expression)
    {
        return " FROM %s WHERE expr(" + indexName + ", '" + expression + "')";
    }

    @Test
    public void testCount() throws Throwable
    {
        for (ConsistencyLevel consistency : List.of(ConsistencyLevel.ONE, ConsistencyLevel.LOCAL_QUORUM))
        {
            UntypedResultSet result = process("SELECT json_index_count(c)" + where("1234"), consistency);
            assertThat(result.one().getLong("system.json_index_count(c)")).isEqualTo(4);
            assertThat(CountingIndex.consistency).isEqualTo(consistency);
        }
        assertThat(CountingIndex.reads).isZero();
    }

    @Test
    public void testCountOfAClient() throws Throwable
    {
        SimpleStatement paged = new SimpleStatement(formatQuery("SELECT json_index_count(c) AS n" + where("123")));
        paged.setFetchSize(1);
        List<Row> rows = sessionNet().execute(paged).all();
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).getLong("n")).isEqualTo(3);
        assertThat(executeNet("SELECT json_index_count(c) FROM %s WHERE expr(" + indexName + ", ?)", "12345")
                   .one().getLong(0)).isEqualTo(5);
        assertThat(CountingIndex.reads).isZero();
    }

    @Test
    public void testOtherSelections() throws Throwable
    {
        for (String selection : List.of("k, json_index_count(c)",
                                        "json_index_count(c), json_index_count(c)",
                                        "CAST(json_index_count(c) AS int)",
                                        "[json_index_count(c)]",
                                        "count(json_index_count(c))",
                                        "json_index_count((text) 'x')"))
            assertRefused("SELECT " + selection + where("1"), NOT_ALONE);
        assertRefused("SELECT k FROM %s WHERE k = 1 AND n = json_index_count('x') ALLOW FILTERING", NOT_ALONE);
        assertRefused("SELECT json_index_count(k)" + where("1"), "k");
    }

    @Test
    public void testClausesNotSupported() throws Throwable
    {
        String select = "SELECT json_index_count(c)" + where("1");
        assertRefused(select + " LIMIT 1", "does not support LIMIT nor OFFSET");
        assertRefused(select + " PER PARTITION LIMIT 1", "does not support LIMIT nor OFFSET");
        assertRefused(select + " LIMIT 1 OFFSET 1", "does not support LIMIT nor OFFSET");
        assertRefused(select + " GROUP BY k", "does not support GROUP BY nor ORDER BY");
        assertRefused("SELECT JSON json_index_count(c)" + where("1"), "does not support DISTINCT nor JSON");
    }

    @Test
    public void testRestrictionsNotSupported() throws Throwable
    {
        for (String other : List.of("k = 1", "k IN (1, 2)", "token(k) > 0", "d = 'y'"))
            assertRefused("SELECT json_index_count(c)" + where("1") + " AND " + other + " ALLOW FILTERING",
                          "as the only restriction");
        assertRefused("SELECT json_index_count(c)" + where("1:1"), "restricts the partition key");
        assertRefused("SELECT json_index_count(c)" + where("1:"), "restricts the partition key");
        assertRefused("SELECT json_index_count(c)" + where("1#desc"), "sorts the rows");
        for (String notCounted : List.of("SELECT json_index_count(c) FROM %s",
                                         "SELECT json_index_count(c) FROM %s WHERE k = 1",
                                         "SELECT json_index_count(d)" + where("1")))
            assertRefused(notCounted, "needs an expression of an index on its column");
        assertThat(CountingIndex.consistency).isNull();
    }

    @Test
    public void testRestrictionsOnClusteringColumns() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, ck int, c text, s int static, PRIMARY KEY (k, ck))");
        indexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'",
                                              CountingIndex.class.getName()));
        for (String other : List.of("ck > 1", "ck = 1", "ck IN (1, 2)", "ck IN ()", "k = 1 AND ck = 1", "s = 1"))
            assertRefused("SELECT json_index_count(c)" + where("1") + " AND " + other + " ALLOW FILTERING",
                          "as the only restriction");
        assertThat(CountingIndex.consistency).isNull();
        assertThat(process("SELECT json_index_count(c)" + where("12"), ConsistencyLevel.ONE).one()
                   .getLong("system.json_index_count(c)")).isEqualTo(2);
    }

    @Test
    public void testLevelsNotSupported()
    {
        String select = "SELECT json_index_count(c)" + where("1");
        for (ConsistencyLevel level : List.of(ConsistencyLevel.SERIAL, ConsistencyLevel.LOCAL_SERIAL,
                                              ConsistencyLevel.NODE_LOCAL))
            assertThatThrownBy(() -> process(select, level)).isInstanceOf(InvalidRequestException.class)
                                                            .hasMessageContaining(level.name());
        assertThatThrownBy(() -> execute(select)).isInstanceOf(InvalidRequestException.class)
                                                 .hasMessageContaining("internal query");
    }

    @Test
    public void testIndexThatDoesNotCount() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, c text)");
        indexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", OtherIndex.class.getName()));
        assertRefused("SELECT json_index_count(c)" + where("1"), "The index " + indexName + " does not count rows");
    }

    private UntypedResultSet process(String query, ConsistencyLevel consistency)
    {
        return QueryProcessor.process(formatQuery(query), consistency);
    }

    private void assertRefused(String query, String message)
    {
        assertThat(catchThrowable(() -> process(query, ConsistencyLevel.ONE)))
        .as(query).isInstanceOf(InvalidRequestException.class).hasMessageContaining(message);
    }

    /** An index of the column {@code c} that does not count. */
    public static class OtherIndex extends IndexPartitionKeysTest.KeysIndex
    {
        public OtherIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public boolean dependsOn(ColumnMetadata column)
        {
            return column.name.toString().equals("c");
        }
    }

    /** The index of the test. */
    public static final class CountingIndex extends OtherIndex
    {
        static volatile ConsistencyLevel consistency;
        static volatile int reads;

        public CountingIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public boolean ordersRows(RowFilter.CustomExpression expression)
        {
            return UTF8Type.instance.compose(expression.getValue()).endsWith("#desc");
        }

        @Override
        public Searcher searcherFor(ReadCommand command)
        {
            reads++;
            return super.searcherFor(command);
        }

        @Override
        public long countRows(RowFilter.CustomExpression expression, PartitionRangeReadQuery range,
                              ConsistencyLevel consistency, ClientState state, Dispatcher.RequestTime requestTime)
        {
            assertThat(range.rowFilter().expressions()).containsExactly(expression);
            CountingIndex.consistency = consistency;
            return expression.getValue().remaining();
        }
    }
}
