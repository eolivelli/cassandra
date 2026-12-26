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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import com.datastax.driver.core.Row;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.PartitionRangeReadQuery;
import org.apache.cassandra.db.ReadQuery;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.schema.IndexMetadata;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Statements whose custom expression orders the rows: the query that the index gives is executed in place of the range
 * read. The expression {@code <c>#desc} of the test index gives the rows whose column {@code c} is {@code <c>}, in
 * descending order of their key.
 */
public class IndexOrderedQueryTest extends CQLTester
{
    private static final int ROWS = 10;
    private static final String MUST_BE_ALONE = "that sorts the rows must be the only restriction";

    private String indexName;

    @BeforeClass
    public static void setUpNetwork()
    {
        requireNetwork();
    }

    @Before
    public void createTableAndIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, c int, d int)");
        indexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'",
                                              DescendingKeysIndex.class.getName()));
        for (int k = 0; k < ROWS; k++)
            execute("INSERT INTO %s (k, c, d) VALUES (?, ?, 0)", k, k % 2);
    }

    private String expression()
    {
        return "expr(" + indexName + ", '1#desc')";
    }

    private static List<Integer> keys(Iterable<Row> result)
    {
        List<Integer> keys = new ArrayList<>();
        for (Row row : result)
            keys.add(row.getInt("k"));
        return keys;
    }

    @Test
    public void testOrderOfTheIndex() throws Throwable
    {
        String select = "SELECT k FROM %s WHERE " + expression();
        assertThat(keys(executeNet(select))).containsExactly(9, 7, 5, 3, 1);
        assertThat(keys(executeNet(select + " LIMIT 2"))).containsExactly(9, 7);
        for (int pageSize = 1; pageSize <= 6; pageSize++)
        {
            assertThat(keys(executeNetWithPaging(select, pageSize))).containsExactly(9, 7, 5, 3, 1);
            assertThat(keys(executeNetWithPaging(select + " LIMIT 4", pageSize))).containsExactly(9, 7, 5, 3);
        }
    }

    @Test
    public void testExpressionWithoutOrder() throws Throwable
    {
        assertThat(keys(executeNet("SELECT k FROM %s WHERE expr(" + indexName + ", '1') AND k = 3 AND d = 0 " +
                                   "ALLOW FILTERING"))).containsExactly(3);
    }

    @Test
    public void testRefusedStatements() throws Throwable
    {
        for (String other : List.of("k = 1", "k IN (1, 2)", "token(k) > 0", "d = 0"))
            assertRefused("SELECT k FROM %s WHERE " + expression() + " AND " + other + " ALLOW FILTERING",
                          MUST_BE_ALONE);
        assertRefused("SELECT count(*) FROM %s WHERE " + expression(), "Aggregates and GROUP BY are not supported");
        assertRefused("SELECT k FROM %s WHERE " + expression() + " GROUP BY k",
                      "Aggregates and GROUP BY are not supported");
        assertRefused("SELECT k FROM %s WHERE " + expression() + " LIMIT 1 OFFSET 1", "OFFSET is not supported");
        assertThatThrownBy(() -> QueryProcessor.process(
            formatQuery("SELECT k FROM %s WHERE " + expression()), ConsistencyLevel.SERIAL))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining("SERIAL is not supported");
    }

    private void assertRefused(String select, String message)
    {
        assertThatThrownBy(() -> execute(select)).isInstanceOf(InvalidRequestException.class)
                                                 .hasMessageContaining(message);
    }

    /**
     * The index of the test, which reads the rows by their keys.
     */
    public static final class DescendingKeysIndex extends IndexPartitionKeysTest.KeysIndex
    {
        public DescendingKeysIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public boolean ordersRows(RowFilter.CustomExpression expression)
        {
            super.ordersRows(expression);
            return UTF8Type.instance.compose(expression.getValue()).endsWith("#desc");
        }

        @Override
        public ReadQuery orderedQuery(RowFilter.CustomExpression expression, PartitionRangeReadQuery range)
        {
            List<SinglePartitionReadCommand> commands = new ArrayList<>();
            for (int k = ROWS - 1; k >= 0; k--)
            {
                ByteBuffer key = Int32Type.instance.decompose(k);
                commands.add(SinglePartitionReadCommand.create(range.metadata(), range.nowInSec(),
                                                               range.columnFilter(), range.rowFilter(),
                                                               range.limits(),
                                                               range.metadata().partitioner.decorateKey(key),
                                                               new ClusteringIndexSliceFilter(Slices.ALL, false)));
            }
            return SinglePartitionReadCommand.Group.create(commands, range.limits());
        }
    }
}
