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
import java.util.List;

import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.PartitionRangeReadQuery;
import org.apache.cassandra.db.ReadQuery;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.db.transform.Transformation;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.transport.Dispatcher.RequestTime;
import org.apache.cassandra.utils.FBUtilities;
import org.mockito.Mockito;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;

/**
 * Statements that select {@code json_index_score}: the index of their custom expression gives the score of each row.
 * The rows of the test index are in descending order of their key {@code k}, and have the score {@code k / 2}.
 */
public class IndexScoreTest extends CQLTester
{
    private static final String NO_SCORE = "sorts the rows by their score";
    private static final int ROWS = 4;
    /** The text whose bytes are those of the integer that the expressions look for. */
    private static final String ONE = "\u0000\u0000\u0000\u0001";

    private String indexName;

    @BeforeClass
    public static void setUpNetwork()
    {
        requireNetwork();
    }

    @Before
    public void createTableAndIndex() throws Throwable
    {
        createTableAndIndex(ScoringIndex.class);
    }

    private void createTableAndIndex(Class<? extends Index> index) throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, c text, d text, l map<int, int>)");
        indexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", index.getName()));
        for (int k = 0; k < ROWS; k++)
            execute("INSERT INTO %s (k, c, d, l) VALUES (?, ?, 'y', {1: 2})", k, ONE);
    }

    private String where(String expression)
    {
        return " FROM %s WHERE expr(" + indexName + ", '" + expression + "')";
    }

    @Test
    public void testScores() throws Throwable
    {
        assertRowsNet(executeNet("SELECT k, json_index_score(c), d" + where("1#desc") + " LIMIT 3"),
                   row(3, 1.5f, "y"), row(2, 1f, "y"), row(1, 0.5f, "y"));
        // twice, inside other functions, and alone
        assertRowsNet(executeNet("SELECT json_index_score(c) AS s, CAST(json_index_score(c) AS text), round(json_index_score(c))" +
                              where("1#desc") + " LIMIT 1"),
                   row(1.5f, "1.5", 2f));
        assertRowsNet(executeNet("SELECT json_index_score(c)" + where("1#desc") + " LIMIT 4"),
                   row(1.5f), row(1f), row(0.5f), row(0f));
        assertRowsNet(executeNet("SELECT JSON k, json_index_score(c)" + where("1#desc") + " LIMIT 1"),
                   row("{\"k\": 3, \"system.json_index_score(c)\": 1.5}"));
    }

    @Test
    public void testColumnsFetchedByEachExecution() throws Throwable
    {
        // the columns of this selection are known only once the marker is bound
        assertRowsNet(executeNet("SELECT l[?], json_index_score(c)" + where("1#desc") + " LIMIT 1", 1), row(2, 1.5f));
    }

    @Test
    public void testNameAndType()
    {
        UntypedResultSet result = process("SELECT json_index_score(c)" + where("1#desc") + " LIMIT 1");
        assertThat(result.metadata().get(0).name.toString()).isEqualTo("system.json_index_score(c)");
        assertThat(result.metadata().get(0).type).isEqualTo(FloatType.instance);
    }

    @Test
    public void testStatementsWithoutScore() throws Throwable
    {
        for (String other : List.of("SELECT json_index_score(c) FROM %s",
                                    "SELECT json_index_score(c) FROM %s WHERE k = 1",
                                    "SELECT json_index_score(c)" + where("1"),
                                    "SELECT json_index_score(d)" + where("1#desc")))
            assertRefused(other, NO_SCORE);
        assertRefused("SELECT json_index_score(c), json_index_score(d)" + where("1#desc"), "one column only");
        assertRefused("SELECT json_index_score((text) 'x')" + where("1#desc"), "must be a column");
        assertRefused("SELECT json_index_score(k)" + where("1#desc"), "k");
        assertRefused("SELECT max(json_index_score(c))" + where("1#desc"), "Aggregates and GROUP BY are not supported");
        assertRefused("SELECT k FROM %s WHERE k = 1 AND d = json_index_score('x') ALLOW FILTERING", "");
    }

    @Test
    public void testDistinct()
    {
        for (String columns : List.of("k, json_index_score(c)", "k, CAST(json_index_score(c) AS text)"))
            assertRefused("SELECT DISTINCT " + columns + where("1#desc"),
                          "json_index_score is not supported with SELECT DISTINCT");
    }

    /** The rows of a query that a caller supplies have no score. */
    @Test
    public void testRowsOfAnotherQuery()
    {
        String text = formatQuery("SELECT k, json_index_score(c)" + where("1#desc") + " LIMIT 1");
        SelectStatement select = (SelectStatement) QueryProcessor.getStatement(text, ClientState.forInternalCalls());
        QueryOptions options = QueryOptions.forInternalCalls(ConsistencyLevel.ONE, List.of());
        QueryState state = QueryState.forInternalCalls();
        ReadQuery other = select.getQuery(options, FBUtilities.nowInSeconds());
        assertThatThrownBy(() -> select.executeWithReadQuery(state, options, other,
                                                             RequestTime.forImmediateExecution()))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessage("json_index_score has no value for the rows of another query");
    }

    @Test
    public void testFunctionOutsideOfASelection() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, f float)");
        assertRefused("INSERT INTO %s (k, f) VALUES (1, json_index_score('x'))",
                      "json_index_score can only be in the selection of a SELECT");
    }

    @Test
    public void testIndexWithoutScores() throws Throwable
    {
        createTableAndIndex(OrderingIndex.class);
        assertRefused("SELECT json_index_score(c)" + where("1#desc"), NO_SCORE);
    }

    private UntypedResultSet process(String query)
    {
        return QueryProcessor.process(formatQuery(query), ConsistencyLevel.ONE);
    }

    private void assertRefused(String query, String message)
    {
        assertThat(catchThrowable(() -> process(query)))
        .as(query).isInstanceOf(InvalidRequestException.class).hasMessageContaining(message);
    }

    /** An index of the column {@code c} that orders the rows and gives them no score. */
    public static class OrderingIndex extends IndexOrderedQueryTest.DescendingKeysIndex
    {
        public OrderingIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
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
    public static final class ScoringIndex extends OrderingIndex
    {
        public ScoringIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public boolean scoresRows(RowFilter.CustomExpression expression)
        {
            return ordersRows(expression);
        }

        @Override
        public ReadQuery orderedQuery(RowFilter.CustomExpression expression, PartitionRangeReadQuery range)
        {
            assertThat(range.columnFilter().queriedColumns()).noneMatch(ColumnMetadata::isSynthetic);
            assertThat(range.columnFilter().fetchedColumns()).noneMatch(ColumnMetadata::isSynthetic);
            ReadQuery query = Mockito.spy(super.orderedQuery(expression, range));
            doAnswer(call -> withScores((PartitionIterator) call.callRealMethod()))
            .when(query).execute(any(), any(), any());
            return query;
        }

        private static PartitionIterator withScores(PartitionIterator partitions)
        {
            return Transformation.apply(partitions, new Transformation<RowIterator>()
            {
                private int k;

                @Override
                protected RowIterator applyToPartition(RowIterator partition)
                {
                    k = Int32Type.instance.compose(partition.partitionKey().getKey());
                    return Transformation.apply(partition, this);
                }

                @Override
                protected Row applyToRow(Row row)
                {
                    ColumnMetadata column = ColumnMetadata.regularColumn("ks", "t", "c", UTF8Type.instance);
                    ByteBuffer score = FloatType.instance.decompose(k / 2f);
                    Row.Builder scored = BTreeRow.unsortedBuilder();
                    scored.newRow(row.clustering());
                    scored.addPrimaryKeyLivenessInfo(row.primaryKeyLivenessInfo());
                    row.cells().forEach(scored::addCell);
                    scored.addCell(BufferCell.live(ColumnMetadata.syntheticScoreColumn(column, FloatType.instance), 0,
                                                   score));
                    return scored.build();
                }
            });
        }
    }
}
