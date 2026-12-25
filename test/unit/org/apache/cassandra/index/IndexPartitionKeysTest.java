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
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import javax.annotation.Nullable;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.ColumnSpecification;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.IMutation;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.ReadQuery;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.service.pager.QueryPager;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Statements whose custom expression restricts them to the partition keys that its index yields: they read those
 * partitions, a window at a time, instead of ranges.
 * <p>
 * The expression of the test index is {@code "<c>"} or {@code "<c>:<keys>"}: it matches the rows whose column
 * {@code c} is {@code <c>}, every row for {@code *}, and with a colon it yields the comma separated keys, none when the
 * list is empty. With a colon, or with {@code #} at the end, it uses the partition key.
 */
public class IndexPartitionKeysTest extends CQLTester
{
    private static final int ROWS = 10;

    private String indexName;
    private boolean nonPartitionRestrictedQueries;
    private int keysWarnThreshold;
    private int keysFailThreshold;

    @BeforeClass
    public static void setUpNetwork()
    {
        requireNetwork();
    }

    @Before
    public void createTableAndIndex() throws Throwable
    {
        nonPartitionRestrictedQueries = Guardrails.instance.getNonPartitionRestrictedQueryEnabled();
        keysWarnThreshold = Guardrails.instance.getPartitionKeysInSelectWarnThreshold();
        keysFailThreshold = Guardrails.instance.getPartitionKeysInSelectFailThreshold();
        createTable("CREATE TABLE %s (k int, b int, c int, PRIMARY KEY (k, b))");
        indexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", KeysIndex.class.getName()));
        // the partitions of even keys have three rows, the others one
        for (int k = 0; k < ROWS; k++)
        {
            for (int b = 0; b < (k % 2 == 0 ? 3 : 1); b++)
                execute("INSERT INTO %s (k, b, c) VALUES (?, ?, ?)", k, b, k % 3);
        }
    }

    @After
    public void restoreSettings()
    {
        KeysIndex.window = 1;
        KeysIndex.evaluates = true;
        StorageProxy.instance.registerQueryTracker(QueryInfoTracker.NOOP);
        Guardrails.instance.setNonPartitionRestrictedQueryEnabled(nonPartitionRestrictedQueries);
        Guardrails.instance.setPartitionKeysInSelectThreshold(keysWarnThreshold, keysFailThreshold);
        KeysIndex.maxRows = 0;
    }

    private String select(String where, String expression)
    {
        return "SELECT k, b FROM %s WHERE " + where + "expr(" + indexName + ", '" + expression + "')";
    }

    private ReadQuery query(String where, String expression)
    {
        return query(select(where, expression));
    }

    private ReadQuery query(String statementText)
    {
        String query = formatQuery(statementText);
        SelectStatement statement = (SelectStatement) QueryProcessor.getStatement(query,
                                                                                 ClientState.forInternalCalls());
        return statement.getQuery(QueryOptions.DEFAULT, FBUtilities.nowInSeconds());
    }

    /**
     * @return the keys of the partitions that the query reads, each with no index plan
     */
    private List<Integer> readKeys(String where, String expression)
    {
        ReadQuery query = query(where, expression);
        if (query.isEmpty())
            return Collections.emptyList();
        assertThat(query).isInstanceOf(SinglePartitionReadCommand.Group.class);
        List<Integer> keys = new ArrayList<>();
        for (SinglePartitionReadCommand command : ((SinglePartitionReadCommand.Group) query).queries)
        {
            assertThat(command.indexQueryPlan()).isNull();
            keys.add(Int32Type.instance.compose(command.partitionKey().getKey()));
        }
        return keys;
    }

    /**
     * @return the keys in token order
     */
    private List<Integer> tokenOrder(int... keys)
    {
        List<DecoratedKey> decorated = new ArrayList<>();
        for (int k : keys)
            decorated.add(currentTableMetadata().partitioner.decorateKey(Int32Type.instance.decompose(k)));
        Collections.sort(decorated);
        List<Integer> sorted = new ArrayList<>();
        for (DecoratedKey key : decorated)
            sorted.add(Int32Type.instance.compose(key.getKey()));
        return sorted;
    }

    /**
     * @return the rows that the statement returns, as (k, b)
     */
    private static List<List<Integer>> rows(UntypedResultSet result)
    {
        List<List<Integer>> rows = new ArrayList<>();
        for (UntypedResultSet.Row row : result)
            rows.add(List.of(row.getInt("k"), row.getInt("b")));
        return rows;
    }

    private static List<List<Integer>> rows(com.datastax.driver.core.ResultSet result)
    {
        List<List<Integer>> rows = new ArrayList<>();
        for (com.datastax.driver.core.Row row : result)
            rows.add(List.of(row.getInt("k"), row.getInt("b")));
        return rows;
    }

    /**
     * @return the rows of the keys, in the order of the keys, whose column c is {@code c}
     */
    private List<List<Integer>> expected(List<Integer> keys, int c)
    {
        List<List<Integer>> rows = new ArrayList<>();
        for (int k : keys)
        {
            if (k < 0 || k >= ROWS || k % 3 != c)
                continue;
            for (int b = 0; b < (k % 2 == 0 ? 3 : 1); b++)
                rows.add(List.of(k, b));
        }
        return rows;
    }

    @Test
    public void testKeysOfTheExpression() throws Throwable
    {
        // token order, each key once, including a key without a row; no plan
        assertThat(readKeys("", "1:4,1,7,1,40")).isEqualTo(tokenOrder(1, 4, 7, 40));
        assertThat(rows(execute(select("", "1:4,1,7,1,40")))).isEqualTo(expected(tokenOrder(1, 4, 7), 1));
        assertThat(rows(execute(select("", "1:4,1,40")))).isEqualTo(expected(tokenOrder(1, 4), 1));
        // the replicas apply the expression to the rows of the keys
        assertThat(rows(execute(select("", "2:4,1")))).isEmpty();

        // no key: nothing is read
        assertThat(query("", "1:").isEmpty()).isTrue();
        assertThat(execute(select("", "1:"))).isEmpty();

        // no restriction: a range read through the index, as before
        assertThat(query("", "1")).isInstanceOf(PartitionRangeReadCommand.class);
        assertThat(((PartitionRangeReadCommand) query("", "1")).indexQueryPlan()).isNotNull();
        assertThat(rows(execute(select("", "1")))).hasSize(expected(tokenOrder(1, 4, 7), 1).size());
    }

    @Test
    public void testPartitionKeyRestrictions() throws Throwable
    {
        // the keys of the expression also restricted by those of the statement
        assertThat(readKeys("k = 4 AND ", "1:4,1")).containsExactly(4);
        assertThat(readKeys("k = 5 AND ", "1:4,1")).isEmpty();
        assertThat(query("k = 5 AND ", "1:4,1").isEmpty()).isTrue();
        assertThat(readKeys("k IN (1, 4, 8) AND ", "1:4,1,7")).isEqualTo(tokenOrder(1, 4));
        assertThat(rows(execute(select("k IN (1, 4, 8) AND ", "1:4,1,7")))).isEqualTo(expected(tokenOrder(1, 4), 1));
        // inside a token range
        List<Integer> all = tokenOrder(1, 4, 7);
        DecoratedKey first = currentTableMetadata().partitioner.decorateKey(Int32Type.instance.decompose(all.get(0)));
        String afterFirst = "token(k) > " + first.getToken().getTokenValue() + " AND ";
        assertThat(readKeys(afterFirst, "1:4,1,7")).isEqualTo(all.subList(1, 3));
        assertThat(rows(execute(select(afterFirst, "1:4,1,7")))).isEqualTo(expected(all.subList(1, 3), 1));
    }

    @Test
    public void testSerialConsistency() throws Throwable
    {
        for (ConsistencyLevel serial : List.of(ConsistencyLevel.SERIAL, ConsistencyLevel.LOCAL_SERIAL))
        {
            assertThat(rows(executeNet(statement(select("", "1:4"), serial)))).isEqualTo(expected(List.of(4), 1));
            // no key: nothing is read
            assertThat(rows(executeNet(statement(select("", "1:"), serial)))).isEmpty();
            assertThatThrownBy(() -> executeNet(statement(select("", "1:4,1"), serial)))
            .isInstanceOf(InvalidQueryException.class)
            .hasMessageContaining("may only be requested for one partition at a time");
            // one key once the restrictions of the statement apply
            assertThat(rows(executeNet(statement(select("k = 1 AND ", "1:4,1"), serial))))
            .isEqualTo(expected(List.of(1), 1));
        }
    }

    private SimpleStatement statement(String query, ConsistencyLevel consistency)
    {
        SimpleStatement statement = new SimpleStatement(formatQuery(query));
        statement.setConsistencyLevel(consistency);
        return statement;
    }

    @Test
    public void testGuardrails() throws Throwable
    {
        // a query with keys does not need a partition restriction
        Guardrails.instance.setNonPartitionRestrictedQueryEnabled(false);
        assertThat(rows(executeNet(select("", "1:4,1")))).isEqualTo(expected(tokenOrder(1, 4), 1));
        assertThatThrownBy(() -> executeNet(select("", "1"))).isInstanceOf(InvalidQueryException.class);
        Guardrails.instance.setNonPartitionRestrictedQueryEnabled(true);

        // the keys of a select, counted after the restrictions of the statement
        Guardrails.instance.setPartitionKeysInSelectThreshold(-1, 2);
        assertThat(rows(executeNet(select("", "1:4,1")))).isEqualTo(expected(tokenOrder(1, 4), 1));
        assertThat(rows(executeNet(select("k IN (1, 4) AND ", "1:4,1,7")))).isEqualTo(expected(tokenOrder(1, 4), 1));
        assertThatThrownBy(() -> executeNet(select("", "1:4,1,7")))
        .isInstanceOf(InvalidQueryException.class)
        .hasMessageContaining("number of partition keys 3 exceeds fail threshold of 2");
    }

    @Test
    public void testIndexHints() throws Throwable
    {
        // the partitions are read without the index, which a hint cannot force
        String hinted = select("", "1:4,1") + " WITH included_indexes = {" + indexName + '}';
        assertThatThrownBy(() -> execute(hinted)).isInstanceOf(InvalidRequestException.class)
                                                 .hasMessageContaining(IndexHints.NON_INCLUDABLE_INDEXES_ERROR);
    }

    @Test
    public void testWindowsAndPages() throws Throwable
    {
        List<Integer> keys = tokenOrder(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 11);
        StringBuilder written = new StringBuilder();
        for (int k = 0; k < ROWS; k++)
            written.append(k).append(',');
        written.append(11);
        for (int c = 0; c < 3; c++)
        {
            String expression = c + ":" + written;
            List<List<Integer>> expected = expected(keys, c);
            for (int window : new int[]{ 1, 2, 3, 100 })
            {
                KeysIndex.window = window;
                String what = "c " + c + ", window " + window;
                assertThat(rows(execute(select("", expression)))).as(what).isEqualTo(expected);
                // without paging, through the coordinator
                assertThat(rows(executeNetWithoutPaging(select("", expression)))).as(what).isEqualTo(expected);
                for (int limit : new int[]{ 1, 2, 5 })
                {
                    List<List<Integer>> first = expected.subList(0, Math.min(limit, expected.size()));
                    assertThat(rows(execute(select("", expression) + " LIMIT " + limit))).as(what).isEqualTo(first);
                    assertThat(rows(executeNetWithoutPaging(select("", expression) + " LIMIT " + limit)))
                    .as(what + ", limit " + limit).isEqualTo(first);
                }
                for (int pageSize : new int[]{ 1, 2, 3, 4, 7, 100 })
                {
                    assertThat(rows(executeNetWithPaging(select("", expression), pageSize)))
                    .as(what + ", page " + pageSize).isEqualTo(expected);
                    assertThat(rows(QueryProcessor.executeInternalWithPaging(formatQuery(select("", expression)),
                                                                             PageSize.inRows(pageSize))))
                    .as(what + ", internal page " + pageSize).isEqualTo(expected);
                    assertThat(rows(executeNetWithPaging(select("", expression) + " LIMIT 4", pageSize)))
                    .as(what + ", page " + pageSize + ", limit 4")
                    .isEqualTo(expected.subList(0, Math.min(4, expected.size())));
                    assertThat(rows(executeNetWithPaging(select("", expression) + " PER PARTITION LIMIT 2",
                                                         pageSize)))
                    .as(what + ", page " + pageSize + ", per partition limit 2")
                    .isEqualTo(perPartition(expected, 2));
                }
            }
        }
    }

    /**
     * A window is read only when the rows of the previous ones do not fill the limit or the page, and all its
     * partitions at once.
     */
    @Test
    public void testWindowsReadOnDemand() throws Throwable
    {
        StringBuilder written = new StringBuilder("1:");
        for (int k = 0; k < ROWS; k++)
            written.append(k).append(',');
        String query = select("", written.toString());

        Map<Integer, Integer> limited = new HashMap<>();
        Map<Integer, Integer> paged = new HashMap<>();
        for (int window : new int[]{ 1, ROWS })
        {
            KeysIndex.window = window;
            KeysExpression.evaluated.set(0);
            assertThat(rows(executeNetWithoutPaging(query + " LIMIT 1"))).hasSize(1);
            limited.put(window, KeysExpression.evaluated.get());

            paged.put(window, evaluatedByPageOfOneRow(written.toString()));
        }
        // one partition at a time stops at the first match; a window reads at least a row of each of its partitions
        assertThat(limited.get(1)).isLessThan(limited.get(ROWS));
        assertThat(limited.get(ROWS)).isGreaterThanOrEqualTo(ROWS);
        // with clustering columns the windows of a page grow from one partition: the second one has the first match
        assertThat(paged.get(1)).isEqualTo(2);
        assertThat(paged.get(ROWS)).isEqualTo(5);

        createTable("CREATE TABLE %s (k int PRIMARY KEY, c int)");
        indexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", KeysIndex.class.getName()));
        for (int k = 0; k < ROWS; k++)
            execute("INSERT INTO %s (k, c) VALUES (?, 1)", k);
        KeysIndex.window = 1;
        assertThat(evaluatedByPageOfOneRow(written.toString())).isEqualTo(1);
        KeysIndex.window = ROWS;
        // without, the first window has as many partitions as the page has rows
        assertThat(evaluatedByPageOfOneRow(written.toString())).isEqualTo(1);
    }

    /**
     * Without clustering columns the first window of a page drops nothing, and a later one is at most twice as large
     * as the windows that the page took before it. When every key matches, a page not larger than the window is one
     * read and drops nothing.
     */
    @Test
    public void testPartitionsReadByPages() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, c int)");
        indexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", KeysIndex.class.getName()));
        int partitions = 300;
        StringBuilder keys = new StringBuilder();
        for (int k = 0; k < partitions; k++)
        {
            execute("INSERT INTO %s (k, c) VALUES (?, ?)", k, k % 3);
            keys.append(k).append(',');
        }
        String all = "SELECT * FROM %s WHERE expr(" + indexName + ", '*:" + keys + "')";
        String third = "SELECT * FROM %s WHERE expr(" + indexName + ", '1:" + keys + "')";
        KeysIndex.window = 128;
        assertPartitionsRead(all, 1, partitions, partitions, 300);
        assertPartitionsRead(all, 10, partitions, partitions, 30);
        assertPartitionsRead(all, 100, partitions, partitions, 3);
        // the second window of the first page has 128 partitions for its last 72 rows
        assertPartitionsRead(all, 200, partitions, partitions + 56, 3);
        assertPartitionsRead(all, 5000, partitions, partitions, 3);

        CountingTracker tracker = new CountingTracker(currentTableMetadata());
        StorageProxy.instance.registerQueryTracker(tracker);
        for (int pageSize : new int[]{ 1, 10, 100, 5000 })
        {
            tracker.commands.set(0);
            assertThat(all(executeNetWithPaging(third, pageSize))).as("page " + pageSize).hasSize(partitions / 3);
            assertThat(tracker.commands.get()).as("page " + pageSize).isBetween(partitions, 3 * partitions);
        }
    }

    private void assertPartitionsRead(String statement, int pageSize, int rows, int partitions, int reads)
    {
        CountingTracker tracker = new CountingTracker(currentTableMetadata());
        StorageProxy.instance.registerQueryTracker(tracker);
        assertThat(all(executeNetWithPaging(statement, pageSize))).as("page " + pageSize).hasSize(rows);
        assertThat(tracker.commands.get()).as("partitions, page " + pageSize).isEqualTo(partitions);
        assertThat(tracker.reads.get()).as("reads, page " + pageSize).isEqualTo(reads);
    }

    /**
     * Every page but the last has as many rows as asked, whatever the windows, and the pages together have every row,
     * with and without clustering columns, for a client and for an internal read.
     */
    @Test
    public void testSizeOfPages() throws Throwable
    {
        String keys = "'*:0,1,2,3,4,5,6,7,8,9')";
        assertSizeOfPages("SELECT * FROM %s WHERE expr(" + indexName + ", " + keys, 2 * ROWS);

        createTable("CREATE TABLE %s (k int PRIMARY KEY, c int)");
        indexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", KeysIndex.class.getName()));
        for (int k = 0; k < ROWS; k++)
            execute("INSERT INTO %s (k, c) VALUES (?, 1)", k);
        assertSizeOfPages("SELECT * FROM %s WHERE expr(" + indexName + ", " + keys, ROWS);
    }

    private void assertSizeOfPages(String statement, int rows)
    {
        for (int window : new int[]{ 1, 2, 3, ROWS })
        {
            KeysIndex.window = window;
            for (int pageSize = 1; pageSize <= rows + 1; pageSize++)
            {
                List<Integer> expected = new ArrayList<>();
                for (int left = rows; left > 0; left -= pageSize)
                    expected.add(Math.min(left, pageSize));
                for (boolean internal : new boolean[]{ true, false })
                {
                    assertThat(sizesOfPages(statement, pageSize, internal))
                    .as(statement + ", window " + window + ", pages of " + pageSize + ", internal " + internal)
                    .isEqualTo(expected);
                }
            }
        }
    }

    private List<Integer> sizesOfPages(String statement, int pageSize, boolean internal)
    {
        List<Integer> sizes = new ArrayList<>();
        PagingState state = null;
        do
        {
            // a new pager for each page, as for a client
            QueryPager pager = query(statement).getPager(state, ProtocolVersion.CURRENT);
            PageSize size = PageSize.inRows(pageSize);
            try (ReadExecutionController controller = internal ? pager.executionController() : null;
                 PartitionIterator page = internal
                                          ? pager.fetchPageInternal(size, controller)
                                          : pager.fetchPage(size, org.apache.cassandra.db.ConsistencyLevel.ONE,
                                                            ClientState.forInternalCalls(),
                                                            Dispatcher.RequestTime.forImmediateExecution()))
            {
                int rows = 0;
                while (page.hasNext())
                {
                    try (RowIterator partition = page.next())
                    {
                        for (; partition.hasNext(); partition.next())
                            rows++;
                    }
                }
                if (rows > 0)
                    sizes.add(rows);
            }
            state = pager.isExhausted() ? null : pager.state();
        }
        while (state != null);
        return sizes;
    }

    /**
     * @return how many rows the replicas evaluate for the first page, of one row, of the query
     */
    private int evaluatedByPageOfOneRow(String expression)
    {
        KeysExpression.evaluated.set(0);
        ReadQuery query = query("SELECT * FROM %s WHERE expr(" + indexName + ", '" + expression + "')");
        QueryPager pager = query.getPager(null, ProtocolVersion.CURRENT);
        try (ReadExecutionController controller = pager.executionController();
             PartitionIterator page = pager.fetchPageInternal(PageSize.inRows(1), controller))
        {
            assertThat(page.hasNext()).isTrue();
            page.next().close();
            assertThat(page.hasNext()).isFalse();
        }
        return KeysExpression.evaluated.get();
    }

    @Test
    public void testWindowOfLessThanOnePartition()
    {
        KeysIndex.window = 0;
        assertThatThrownBy(() -> query("", "1:4,1")).isInstanceOf(IllegalStateException.class)
                                                    .hasMessageContaining("reads 0 partitions at once");
        // not asked without keys
        assertThat(query("", "1")).isInstanceOf(PartitionRangeReadCommand.class);
        List<SinglePartitionReadCommand> commands = ((SinglePartitionReadCommand.Group) query("k IN (1, 4) AND ", "1"))
                                                    .queries;
        assertThatThrownBy(() -> SinglePartitionReadCommand.Group.windowed(commands, commands.get(0).limits(), 0))
        .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * A reversed read keeps the order of its rows, on a page too. Only a pager reads a reversed group of keys in
     * pages: a statement refuses to page an {@code ORDER BY} beside {@code IN}, and aggregates page in bytes.
     */
    @Test
    public void testReversedRead() throws Throwable
    {
        String keys = "k IN (0, 3, 6, 9) AND ";
        String descending = select(keys, "0:0,3,6,9") + " ORDER BY b DESC";
        String counting = "SELECT k, b, count(*) FROM %s WHERE " + keys + "expr(" + indexName + ", '0:0,3,6,9') " +
                          "ORDER BY b DESC";
        KeysIndex.window = 1;
        List<List<String>> expected = all(executeNetWithoutPaging(descending));
        assertThat(expected).hasSize(8);
        assertThat(expected.get(0).get(1)).isEqualTo(hex(Int32Type.instance.decompose(2)));
        List<List<String>> expectedCount = all(executeNetWithoutPaging(counting));
        // a page returns the partitions in token order, each in reversed clustering order
        List<List<String>> expectedPage = page(descending);
        assertThat(expectedPage).hasSize(8);
        assertThat(expectedPage.get(0).get(1)).isEqualTo(hex(Int32Type.instance.decompose(2)));
        for (int window : new int[]{ 2, 4 })
        {
            KeysIndex.window = window;
            assertThat(all(executeNetWithoutPaging(descending))).as("window " + window).isEqualTo(expected);
            assertThat(all(executeNetWithoutPaging(counting))).as("window " + window).isEqualTo(expectedCount);
            assertThat(page(descending)).as("window " + window).isEqualTo(expectedPage);
        }
    }

    /**
     * @return the key and the clustering value of the rows of the first page of the statement, of 100 rows
     */
    private List<List<String>> page(String statement)
    {
        QueryPager pager = query(statement).getPager(null, ProtocolVersion.CURRENT);
        try (ReadExecutionController controller = pager.executionController();
             PartitionIterator page = pager.fetchPageInternal(PageSize.inRows(100), controller))
        {
            return all(page);
        }
    }

    /**
     * Partitions larger than the page are read one at a time and once: a window reads no row for nothing.
     */
    @Test
    public void testPartitionsLargerThanThePage() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, b int, c int, PRIMARY KEY (k, b))");
        indexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", KeysIndex.class.getName()));
        int partitions = 6;
        // each partition fills two pages
        int rows = 8;
        int pageSize = 4;
        for (int k = 0; k < partitions; k++)
        {
            for (int b = 0; b < rows; b++)
                execute("INSERT INTO %s (k, b, c) VALUES (?, ?, 1)", k, b);
        }
        String query = select("", "1:0,1,2,3,4,5");
        Map<Integer, Integer> evaluated = new HashMap<>();
        List<List<String>> expected = null;
        for (int window : new int[]{ 1, partitions })
        {
            KeysIndex.window = window;
            KeysExpression.evaluated.set(0);
            List<List<String>> read = all(executeNetWithPaging(query, pageSize));
            evaluated.put(window, KeysExpression.evaluated.get());
            if (expected == null)
                expected = read;
            assertThat(read).as("window " + window).isEqualTo(expected);
        }
        assertThat(expected).hasSize(partitions * rows);
        assertThat(evaluated.get(partitions)).isEqualTo(evaluated.get(1));
    }

    /**
     * A window whose keys have no row is followed by the next window, not by a read of one partition.
     */
    @Test
    public void testWindowsWithoutRows()
    {
        StringBuilder missing = new StringBuilder("1:");
        for (int k = 100; k < 140; k++)
            missing.append(k).append(',');
        CountingTracker tracker = new CountingTracker(currentTableMetadata());
        StorageProxy.instance.registerQueryTracker(tracker);
        KeysIndex.window = 4;
        assertThat(all(executeNetWithPaging(select("", missing.toString()), 5))).isEmpty();
        // windows of 1, 2 and then 4 keys, and one key left alone
        assertThat(tracker.reads.get()).isEqualTo(12);
    }

    /**
     * A read that is not paged is one read for the query tracker and the request sensors, whatever its windows.
     */
    @Test
    public void testOneTrackedReadWithoutPaging()
    {
        CountingTracker tracker = new CountingTracker(currentTableMetadata());
        StorageProxy.instance.registerQueryTracker(tracker);
        KeysIndex.window = 2;
        assertThat(all(executeNetWithoutPaging(select("", "*:0,1,2,3,4,5,6,7,8,9")))).hasSize(20);
        assertThat(tracker.reads.get()).isEqualTo(1);
        assertThat(tracker.commands.get()).isEqualTo(ROWS);
        assertThat(tracker.done.get()).isEqualTo(1);
        assertThat(tracker.rows.get()).isEqualTo(20);
    }

    /**
     * Keys are refused from an index that does not evaluate its expressions on rows: every row of the keys would match.
     */
    @Test
    public void testKeysOfAnIndexThatDoesNotEvaluate()
    {
        KeysIndex.evaluates = false;
        assertThatThrownBy(() -> query("", "1:4,1")).isInstanceOf(IllegalStateException.class)
                                                    .hasMessageContaining("does not evaluate its expressions");
        assertThat(query("", "1")).isInstanceOf(PartitionRangeReadCommand.class);
    }

    /**
     * The shapes read one partition at a time, or with a page in rows, return what they return without windows.
     */
    @Test
    public void testShapesOfStatements() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, b int, c int, s int static, PRIMARY KEY (k, b))");
        indexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", KeysIndex.class.getName()));
        for (int k = 0; k < ROWS; k++)
        {
            execute("INSERT INTO %s (k, s) VALUES (?, ?)", k, k);
            // the partitions of keys that are multiples of 3 have only static data
            for (int b = 0; k % 3 != 0 && b < k % 4; b++)
                execute("INSERT INTO %s (k, b, c) VALUES (?, ?, ?)", k, b, b % 2);
        }
        String keys = "0,1,2,3,4,5,6,7,8,9,11";
        String expr = "expr(" + indexName + ", '*:" + keys + "')";
        String[] statements = { "SELECT k, b, s FROM %s WHERE " + expr,
                                "SELECT k, s FROM %s WHERE " + expr + " PER PARTITION LIMIT 1",
                                "SELECT count(*) FROM %s WHERE " + expr,
                                "SELECT k, count(*) FROM %s WHERE " + expr + " GROUP BY k",
                                "SELECT k, b FROM %s WHERE expr(" + indexName + ", '1:" + keys + "')" };
        // an aggregate over the keys of an index is not an aggregate without a partition key
        assertThat(executeNetWithoutPaging(statements[2]).getExecutionInfo().getWarnings()).isEmpty();
        assertThat(executeNetWithoutPaging("SELECT count(*) FROM %s WHERE expr(" + indexName + ", '1')")
                   .getExecutionInfo().getWarnings()).contains("Aggregation query used without partition key");
        for (String statement : statements)
        {
            KeysIndex.window = 1;
            List<List<String>> expected = all(executeNetWithoutPaging(statement));
            assertThat(expected).as(statement).isNotEmpty();
            for (int window : new int[]{ 1, 2, 5 })
            {
                KeysIndex.window = window;
                String what = statement + ", window " + window;
                assertThat(all(executeNetWithoutPaging(statement))).as(what).isEqualTo(expected);
                for (int pageSize : new int[]{ 1, 2, 3, 7 })
                {
                    assertThat(all(executeNetWithPaging(statement, pageSize))).as(what + ", page " + pageSize)
                                                                              .isEqualTo(expected);
                }
                if (!statement.contains("count("))
                {
                    // a page in bytes is read one partition at a time
                    assertThat(all(QueryProcessor.executeInternalWithPaging(formatQuery(statement),
                                                                            PageSize.inBytes(40))))
                    .as(what + ", page in bytes").isEqualTo(expected);
                }
            }
        }
    }

    /**
     * A prepared statement reads the keys of its bound values, each execution anew; a page resumes at the key of its
     * paging state, and ends when the index no longer yields that key.
     */
    @Test
    public void testBoundValuesAndPagingStates() throws Throwable
    {
        KeysIndex.window = 3;
        String prepared = "SELECT k, b FROM %s WHERE expr(" + indexName + ", ?)";
        assertThat(rows(execute(prepared, "1:4,1"))).isEqualTo(expected(tokenOrder(1, 4), 1));
        assertThat(rows(execute(prepared, "1:7"))).isEqualTo(expected(List.of(7), 1));
        assertThat(rows(execute(prepared, "2:2,5,8"))).isEqualTo(expected(tokenOrder(2, 5, 8), 2));

        List<Integer> keys = tokenOrder(1, 4, 7);
        QueryPager first = query("", "1:1,4,7").getPager(null, ProtocolVersion.CURRENT);
        try (ReadExecutionController controller = first.executionController();
             PartitionIterator page = first.fetchPageInternal(PageSize.inRows(1), controller))
        {
            assertThat(all(page)).hasSize(1);
        }
        PagingState state = first.state();
        assertThat(state).isNotNull();
        // the same keys go on with the page
        List<List<Integer>> rest = rows(query("", "1:1,4,7"), state);
        assertThat(rest).isEqualTo(expected(keys, 1).subList(1, expected(keys, 1).size()));
        // without the key of the paging state the result ends
        int stateKey = Int32Type.instance.compose(state.partitionKey);
        StringBuilder others = new StringBuilder("1:");
        for (int k : keys)
        {
            if (k != stateKey)
                others.append(k).append(',');
        }
        assertThat(rows(query("", others.toString()), state)).isEmpty();
    }

    /**
     * {@code DISTINCT} is refused with the expression of an index that evaluates its expressions on rows.
     */
    @Test
    public void testDistinct()
    {
        for (String expression : new String[]{ "1", "1:4,1" })
        {
            assertThatThrownBy(() -> query("SELECT DISTINCT k FROM %s WHERE expr(" + indexName + ", '" + expression +
                                           "')"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("SELECT DISTINCT is not supported with an expression of the index " + indexName);
        }
        KeysIndex.evaluates = false;
        assertThat(query("SELECT DISTINCT k FROM %s WHERE expr(" + indexName + ", '1')"))
        .isInstanceOf(PartitionRangeReadCommand.class);
    }

    /**
     * A partition key restricted in part is refused with the expression of an index that evaluates its expressions on
     * rows; the whole key, its token only or nothing is accepted.
     */
    @Test
    public void testPartialPartitionKey() throws Throwable
    {
        createTable("CREATE TABLE %s (k1 int, k2 int, c int, PRIMARY KEY ((k1, k2)))");
        indexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", KeysIndex.class.getName()));
        execute("INSERT INTO %s (k1, k2, c) VALUES (1, 2, 1)");
        String expr = "expr(" + indexName + ", '1')";
        for (String where : new String[]{ "k1 = 1 AND ", "k2 = 2 AND ", "token(k1, k2) > 0 AND k1 = 1 AND " })
        {
            assertThatThrownBy(() -> execute("SELECT * FROM %s WHERE " + where + expr + " ALLOW FILTERING"))
            .as(where)
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("An expression of the index " + indexName + " needs the whole partition key " +
                                  "restricted, or none of it");
        }
        // IN on a part of the key is refused beside any index
        assertThatThrownBy(() -> execute("SELECT * FROM %s WHERE k2 IN (1, 2) AND " + expr + " ALLOW FILTERING"))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining("with IN clause for the PRIMARY KEY are not supported");
        for (String where : new String[]{ "k1 = 1 AND k2 = 2 AND ", "k1 = 1 AND k2 IN (2, 3) AND ",
                                          "token(k1, k2) >= token(1, 2) AND ", "" })
            assertRows(execute("SELECT k1, k2 FROM %s WHERE " + where + expr + " ALLOW FILTERING"), row(1, 2));
        KeysIndex.evaluates = false;
        assertThat(query("SELECT * FROM %s WHERE k1 = 1 AND " + expr + " ALLOW FILTERING"))
        .isInstanceOf(PartitionRangeReadCommand.class);
    }

    /**
     * A restriction on a column outside the primary key, beside the expression of an index that evaluates its
     * expressions on rows, is accepted at {@code ONE} and {@code LOCAL_ONE} only, point reads and reads of the keys
     * of the index included.
     */
    @Test
    public void testOtherColumns() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, b int, c int, d int, e int, PRIMARY KEY (k, b))");
        indexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", KeysIndex.class.getName()));
        createIndex("CREATE INDEX ON %s(e) USING 'sai'");
        String expr = "expr(" + indexName + ", '1')";
        String[] others = { "SELECT * FROM %s WHERE d = 1 AND " + expr + " ALLOW FILTERING",
                            "SELECT * FROM %s WHERE e = 1 AND " + expr,
                            "SELECT * FROM %s WHERE k = 1 AND d = 1 AND " + expr + " ALLOW FILTERING",
                            "SELECT * FROM %s WHERE k = 1 AND b = 1 AND d = 1 AND " + expr + " ALLOW FILTERING",
                            "SELECT * FROM %s WHERE (d = 1 OR e = 1) AND " + expr + " ALLOW FILTERING",
                            "SELECT * FROM %s WHERE d = 1 AND expr(" + indexName + ", '1:1,4') ALLOW FILTERING" };
        String[] keysOnly = { "SELECT * FROM %s WHERE " + expr,
                              "SELECT * FROM %s WHERE k = 1 AND " + expr,
                              "SELECT * FROM %s WHERE k = 1 AND b = 1 AND " + expr,
                              "SELECT * FROM %s WHERE b = 1 AND " + expr + " ALLOW FILTERING",
                              "SELECT * FROM %s WHERE token(k) > 0 AND " + expr };
        String indexedKeys = "SELECT * FROM %s WHERE expr(" + indexName + ", '1:1,4')";
        for (org.apache.cassandra.db.ConsistencyLevel level : org.apache.cassandra.db.ConsistencyLevel.values())
        {
            boolean oneReplica = level == org.apache.cassandra.db.ConsistencyLevel.ONE
                                 || level == org.apache.cassandra.db.ConsistencyLevel.LOCAL_ONE;
            for (String statement : others)
            {
                if (oneReplica)
                {
                    query(statement, level);
                    continue;
                }
                assertThatThrownBy(() -> query(statement, level))
                .as(statement + " at " + level)
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("An expression of the index " + indexName + " beside a restriction on " +
                                      "another column is supported at ONE and LOCAL_ONE only, not at " + level);
            }
            if (level == org.apache.cassandra.db.ConsistencyLevel.NODE_LOCAL)
                continue;
            for (String statement : keysOnly)
                query(statement, level);
            // a serial read takes one partition
            if (!level.isSerialConsistency())
                query(indexedKeys, level);
        }
        KeysIndex.evaluates = false;
        query(others[0], org.apache.cassandra.db.ConsistencyLevel.QUORUM);
    }

    /**
     * The expression of an index that evaluates its expressions on rows is refused under an {@code OR}, at every
     * level and wherever the {@code OR} is, also when its other branch matches every row or none. In a conjunction,
     * parentheses or not, it is accepted.
     */
    @Test
    public void testDisjunctions() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, c int, d int, e int)");
        indexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", KeysIndex.class.getName()));
        createIndex("CREATE INDEX ON %s(e) USING 'sai'");
        for (int k = 0; k < ROWS; k++)
            execute("INSERT INTO %s (k, c, d, e) VALUES (?, ?, ?, ?)", k, k % 3, k % 2, k % 4);
        String expr = "expr(" + indexName + ", '1')";
        String keys = "expr(" + indexName + ", '1:1,4')";
        String[] refused = { expr + " OR d = 1",
                             "d = 1 OR " + expr,
                             expr + " OR e = 1",
                             keys + " OR d = 1",
                             "d = 1 AND (" + expr + " OR e = 1)",
                             "k = 1 AND (" + expr + " OR d = 1)",
                             "token(k) > 0 AND (" + expr + " OR d = 1)",
                             expr + " OR (d = 1 AND e = 1)",
                             "(" + expr + " AND d = 1) OR e = 1",
                             expr + " AND d = 1 OR e = 1",
                             "d = 1 OR (e = 1 AND (" + expr + " OR d = 0))",
                             expr + " AND (" + keys + " OR d = 1)",
                             "(" + expr + " OR d = 1) AND (" + expr + " OR e = 1)",
                             expr + " OR d IN ()",
                             expr + " OR d NOT IN ()" };
        for (String where : refused)
        {
            String statement = "SELECT k FROM %s WHERE " + where + " ALLOW FILTERING";
            for (org.apache.cassandra.db.ConsistencyLevel level : org.apache.cassandra.db.ConsistencyLevel.values())
            {
                assertThatThrownBy(() -> query(statement, level))
                .as(where + " at " + level)
                .isInstanceOf(InvalidRequestException.class)
                .hasMessage("An expression of the index " + indexName + " cannot be under an OR");
            }
        }
        String prepared = "SELECT k FROM %s WHERE expr(" + indexName + ", ?) OR d = ? ALLOW FILTERING";
        assertThatThrownBy(() -> executeNet(prepared, "1", 1))
        .isInstanceOf(InvalidQueryException.class)
        .hasMessageContaining("cannot be under an OR");
        // two expressions side by side are refused whatever their index
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE " + expr + " OR " + expr + " ALLOW FILTERING"))
        .hasMessageContaining("Multiple custom index expressions");
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE (" + expr + ") AND (" + expr + ") ALLOW FILTERING"))
        .hasMessageContaining("Multiple custom index expressions");

        // c = 1 in the partitions 1, 4 and 7
        assertRows(execute("SELECT k FROM %s WHERE d = 0 AND (e = 0 AND (" + expr + ")) ALLOW FILTERING"), row(4));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE " + expr + " AND (d = 0 OR e = 3) ALLOW FILTERING"),
                                row(4), row(7));
        KeysIndex.evaluates = false;
        query("SELECT k FROM %s WHERE " + refused[0] + " ALLOW FILTERING",
              org.apache.cassandra.db.ConsistencyLevel.QUORUM);
    }

    /**
     * At {@code NODE_LOCAL} the expression of an index that evaluates its expressions on rows is refused in a range
     * read and accepted in a read of partitions by key.
     */
    @Test
    public void testNodeLocal()
    {
        org.apache.cassandra.db.ConsistencyLevel nodeLocal = org.apache.cassandra.db.ConsistencyLevel.NODE_LOCAL;
        for (String where : new String[]{ "", "token(k) > 0 AND " })
        {
            assertThatThrownBy(() -> query(select(where, "1"), nodeLocal))
            .as(where)
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("An expression of the index " + indexName + " is supported at NODE_LOCAL only in " +
                                  "a read of partitions by key");
        }
        for (String where : new String[]{ "k = 1 AND ", "k IN (1, 4) AND " })
            assertThat(query(select(where, "1"), nodeLocal)).isInstanceOf(SinglePartitionReadCommand.Group.class);
        assertThat(query(select("", "1:1,4"), nodeLocal)).isInstanceOf(SinglePartitionReadCommand.Group.class);
        assertThat(query(select("", "1:"), nodeLocal).isEmpty()).isTrue();
        KeysIndex.evaluates = false;
        assertThat(query(select("", "1"), nodeLocal)).isInstanceOf(PartitionRangeReadCommand.class);
    }

    /**
     * The aggregates of a range read with the expression of an index that evaluates its expressions on rows read at
     * most the rows of the bound of the index, for each page of a {@code GROUP BY}, and fail beyond; those of reads
     * by key are not bounded.
     */
    @Test
    public void testAggregatesOfRanges() throws Throwable
    {
        // c = 1 in the partitions 1, 4 and 7, of 1, 3 and 1 rows
        String count = "SELECT count(*) FROM %s WHERE expr(" + indexName + ", '1')";
        String grouped = "SELECT k, count(*) FROM %s WHERE expr(" + indexName + ", '1') GROUP BY k";
        String byKeys = "SELECT count(*) FROM %s WHERE expr(" + indexName + ", '1:1,4,7')";
        String rows = select("", "1");
        // not bounded
        assertRows(execute(count), row(5L));
        KeysIndex.maxRows = 5;
        assertRows(execute(count), row(5L));
        assertThat(executeNet(count).one().getLong(0)).isEqualTo(5L);
        assertRowsIgnoringOrder(execute(grouped), row(1, 1L), row(4, 3L), row(7, 1L));
        assertThat(all(executeNetWithPaging(grouped, 1))).hasSize(3);

        KeysIndex.maxRows = 4;
        String beyond = "more than 4 rows";
        for (String statement : new String[]{ count, grouped })
        {
            assertThatThrownBy(() -> execute(statement)).as(statement)
                                                         .isInstanceOf(InvalidRequestException.class)
                                                         .hasMessage(beyond);
            assertThatThrownBy(() -> executeNet(statement)).as(statement)
                                                            .isInstanceOf(InvalidQueryException.class)
                                                            .hasMessage(beyond);
        }
        // the bound holds for each page of groups
        assertThat(all(executeNetWithPaging(grouped, 1))).hasSize(3);
        // with an offset the groups are read at once
        assertThatThrownBy(() -> executeNetWithPaging(grouped + " LIMIT 1 OFFSET 2", 1).all())
        .isInstanceOf(InvalidQueryException.class)
        .hasMessage(beyond);
        assertRows(execute(byKeys), row(5L));
        assertThat(execute(rows).size()).isEqualTo(5);

        // the read stops at one row more than the bound, on a replica too
        String countAll = "SELECT count(*) FROM %s WHERE expr(" + indexName + ", '*')";
        String groupAll = "SELECT k, count(*) FROM %s WHERE expr(" + indexName + ", '*') GROUP BY k";
        for (String statement : new String[]{ countAll, groupAll })
        {
            KeysExpression.evaluated.set(0);
            assertThatThrownBy(() -> execute(statement)).isInstanceOf(InvalidRequestException.class);
            assertThat(KeysExpression.evaluated.get()).as(statement).isEqualTo(5);
            KeysExpression.evaluated.set(0);
            assertThatThrownBy(() -> executeNet(statement)).isInstanceOf(InvalidQueryException.class);
            // each row once on the replica and twice on the coordinator, which protects the read and filters it again
            assertThat(KeysExpression.evaluated.get()).as(statement).isEqualTo(3 * 5);
        }

        // the bound does not change the limit of the groups
        KeysIndex.maxRows = 2 * ROWS;
        for (int limit = 1; limit <= ROWS + 1; limit++)
        {
            assertThat(all(executeNet(groupAll + " LIMIT " + limit))).hasSize(Math.min(limit, ROWS));
            assertThat(all(executeNetWithPaging(groupAll + " LIMIT " + limit, 3))).hasSize(Math.min(limit, ROWS));
        }
        KeysIndex.maxRows = Integer.MAX_VALUE;
        assertRows(execute(countAll), row(2L * ROWS));
        assertThat(all(executeNet(groupAll))).hasSize(ROWS);
        assertThat(executeNet(countAll).one().getLong(0)).isEqualTo(2L * ROWS);
    }

    private ReadQuery query(String statementText, org.apache.cassandra.db.ConsistencyLevel level)
    {
        String query = formatQuery(statementText);
        SelectStatement statement = (SelectStatement) QueryProcessor.getStatement(query,
                                                                                  ClientState.forInternalCalls());
        return statement.getQuery(QueryOptions.forInternalCalls(level, Collections.emptyList()),
                                  FBUtilities.nowInSeconds());
    }

    /**
     * @return the rows (k, b) of the rest of the query after the paging state
     */
    private static List<List<Integer>> rows(ReadQuery query, PagingState state)
    {
        QueryPager pager = query.getPager(state, ProtocolVersion.CURRENT);
        List<List<Integer>> rows = new ArrayList<>();
        while (!pager.isExhausted())
        {
            try (ReadExecutionController controller = pager.executionController();
                 PartitionIterator page = pager.fetchPageInternal(PageSize.inRows(100), controller))
            {
                while (page.hasNext())
                {
                    try (RowIterator partition = page.next())
                    {
                        int k = Int32Type.instance.compose(partition.partitionKey().getKey());
                        while (partition.hasNext())
                        {
                            Row row = partition.next();
                            rows.add(List.of(k, Int32Type.instance.compose(row.clustering().bufferAt(0))));
                        }
                    }
                }
            }
        }
        return rows;
    }

    /**
     * @return the values of every column of the rows
     */
    private static List<List<String>> all(com.datastax.driver.core.ResultSet result)
    {
        List<List<String>> rows = new ArrayList<>();
        int columns = result.getColumnDefinitions().size();
        for (com.datastax.driver.core.Row row : result)
        {
            List<String> values = new ArrayList<>(columns);
            for (int i = 0; i < columns; i++)
                values.add(hex(row.getBytesUnsafe(i)));
            rows.add(values);
        }
        return rows;
    }

    private static List<List<String>> all(UntypedResultSet result)
    {
        List<List<String>> rows = new ArrayList<>();
        for (UntypedResultSet.Row row : result)
        {
            List<String> values = new ArrayList<>();
            for (ColumnSpecification column : row.getColumns())
                values.add(hex(row.getBytes(column.name.toString())));
            rows.add(values);
        }
        return rows;
    }

    /**
     * @return the key and the clustering value of each row, the static rows left out
     */
    private static List<List<String>> all(PartitionIterator partitions)
    {
        List<List<String>> rows = new ArrayList<>();
        while (partitions.hasNext())
        {
            try (RowIterator partition = partitions.next())
            {
                while (partition.hasNext())
                {
                    Row row = partition.next();
                    rows.add(List.of(hex(partition.partitionKey().getKey()), hex(row.clustering().bufferAt(0))));
                }
            }
        }
        return rows;
    }

    private static String hex(@Nullable ByteBuffer value)
    {
        return value == null ? "null" : ByteBufferUtil.bytesToHex(value);
    }

    /**
     * Counts the single-partition reads of one table that the coordinator tracks, their commands, ends and returned
     * rows. The driver reads the schema tables on its own, a second after a change of the schema.
     */
    private static final class CountingTracker implements QueryInfoTracker
    {
        final AtomicInteger reads = new AtomicInteger();
        final AtomicInteger commands = new AtomicInteger();
        final AtomicInteger done = new AtomicInteger();
        final AtomicInteger rows = new AtomicInteger();
        private final TableId counted;

        CountingTracker(TableMetadata table)
        {
            counted = table.id;
        }

        @Override
        public WriteTracker onWrite(ClientState state, boolean isLogged, Collection<? extends IMutation> mutations,
                                    org.apache.cassandra.db.ConsistencyLevel consistencyLevel)
        {
            return WriteTracker.NOOP;
        }

        @Override
        public ReadTracker onRead(ClientState state, TableMetadata table, List<SinglePartitionReadCommand> commands,
                                  org.apache.cassandra.db.ConsistencyLevel consistencyLevel)
        {
            if (!table.id.equals(counted))
                return ReadTracker.NOOP;
            reads.incrementAndGet();
            this.commands.addAndGet(commands.size());
            return new ReadTracker()
            {
                @Override
                public void onReplicaPlan(ReplicaPlan.ForRead<?, ?> replicaPlan)
                {
                }

                @Override
                public void onPartition(DecoratedKey partitionKey)
                {
                }

                @Override
                public void onRow(Row row)
                {
                }

                @Override
                public void onFilteredPartition(DecoratedKey partitionKey)
                {
                }

                @Override
                public void onFilteredRow(Row row)
                {
                    rows.incrementAndGet();
                }

                @Override
                public void onDone()
                {
                    done.incrementAndGet();
                }

                @Override
                public void onError(Throwable exception)
                {
                }
            };
        }

        @Override
        public ReadTracker onRangeRead(ClientState state, TableMetadata table, PartitionRangeReadCommand command,
                                       org.apache.cassandra.db.ConsistencyLevel consistencyLevel)
        {
            return ReadTracker.NOOP;
        }

        @Override
        public LWTWriteTracker onLWTWrite(ClientState state, TableMetadata table, DecoratedKey key,
                                          org.apache.cassandra.db.ConsistencyLevel serialConsistency,
                                          org.apache.cassandra.db.ConsistencyLevel commitConsistency)
        {
            return LWTWriteTracker.NOOP;
        }
    }

    private static List<List<Integer>> perPartition(List<List<Integer>> rows, int limit)
    {
        List<List<Integer>> kept = new ArrayList<>();
        for (List<Integer> row : rows)
        {
            if (row.get(1) < limit)
                kept.add(row);
        }
        return kept;
    }

    /**
     * An index whose expressions evaluate the rows on the replicas and may yield partition keys. Its group plans
     * range reads only.
     */
    public static final class KeysIndex extends StubIndex
    {
        static volatile int window = 1;
        static volatile boolean evaluates = true;
        /** The bound of the aggregates, none if 0. */
        static volatile int maxRows = 0;
        /** Runs once the expression of a statement is made. */
        public static volatile Runnable onExpression = () -> {};

        private final ColumnFamilyStore table;

        public KeysIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
            this.table = baseCfs;
        }

        @Override
        public void register(IndexRegistry registry)
        {
            registry.registerIndex(this, new Index.Group.Key(this), RangesOnlyGroup::new);
        }

        @Override
        public boolean evaluatesCustomExpressions()
        {
            return evaluates;
        }

        @Override
        public Set<ColumnMetadata> customExpressionColumns()
        {
            super.customExpressionColumns();
            return Collections.singleton(table.metadata().getColumn(ColumnIdentifier.getInterned("c", false)));
        }

        @Override
        public RowFilter.CustomExpression customExpressionFor(TableMetadata metadata, ByteBuffer value)
        {
            onExpression.run();
            return new KeysExpression(metadata, getIndexMetadata(), value);
        }

        @Override
        public RowFilter.CustomExpression customExpressionForReplica(TableMetadata metadata, ByteBuffer value)
        {
            return new KeysExpression(metadata, getIndexMetadata(), value);
        }

        @Override
        @Nullable
        public List<ByteBuffer> partitionKeysFor(RowFilter.CustomExpression expression)
        {
            super.partitionKeysFor(expression);
            String text = UTF8Type.instance.compose(expression.getValue());
            int colon = text.indexOf(':');
            if (colon < 0)
                return null;
            List<ByteBuffer> keys = new ArrayList<>();
            for (String key : text.substring(colon + 1).split(","))
            {
                if (!key.isEmpty())
                    keys.add(Int32Type.instance.decompose(Integer.parseInt(key)));
            }
            return keys;
        }

        @Override
        public int partitionKeysReadWindow()
        {
            super.partitionKeysReadWindow();
            return window;
        }

        @Override
        public boolean expressionUsesPartitionKey(RowFilter.CustomExpression expression)
        {
            String text = UTF8Type.instance.compose(expression.getValue());
            return text.indexOf(':') >= 0 || text.endsWith("#");
        }

        @Override
        @Nullable
        public AggregateBound aggregateBound()
        {
            super.aggregateBound();
            return maxRows == 0 ? null : new AggregateBound(maxRows, "more than " + maxRows + " rows");
        }
    }

    private static final class RangesOnlyGroup extends StubIndexGroup
    {
        @Override
        public Index.QueryPlan queryPlanFor(RowFilter rowFilter)
        {
            Index index = getIndexes().iterator().next();
            for (RowFilter.Expression expression : rowFilter.expressions())
            {
                if (expression.isCustom())
                    return new StubQueryPlan(index, index.getPostIndexQueryFilter(rowFilter));
            }
            return null;
        }

        @Override
        public Index.QueryPlan queryPlanFor(RowFilter filter, boolean singlePartition)
        {
            return singlePartition ? null : queryPlanFor(filter);
        }
    }

    private static final class KeysExpression extends RowFilter.CustomExpression
    {
        static final AtomicInteger evaluated = new AtomicInteger();

        @Nullable
        private final Integer wanted;

        KeysExpression(TableMetadata table, IndexMetadata index, ByteBuffer value)
        {
            super(table, index, value);
            String text = UTF8Type.instance.compose(value);
            String c = text.split("[:#]", 2)[0];
            wanted = c.equals("*") ? null : Integer.parseInt(c);
        }

        @Override
        public boolean isSatisfiedBy(TableMetadata metadata, DecoratedKey partitionKey, Row row, long nowInSec)
        {
            evaluated.incrementAndGet();
            Cell<?> cell = row.getCell(metadata.getColumn(ColumnIdentifier.getInterned("c", false)));
            return wanted == null || (cell != null && Int32Type.instance.compose(cell.buffer()) == wanted);
        }
    }
}
