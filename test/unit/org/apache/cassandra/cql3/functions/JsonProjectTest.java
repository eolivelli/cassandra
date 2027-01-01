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

package org.apache.cassandra.cql3.functions;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.ResultSetFuture;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.exceptions.InvalidRequestException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The function {@code json_project} in statements, on a table without any index.
 */
@RunWith(BMUnitRunner.class)
public class JsonProjectTest extends CQLTester
{
    private static final AtomicInteger parsedProjections = new AtomicInteger();

    @BeforeClass
    public static void setUpNetwork()
    {
        requireNetwork();
    }

    @Before
    public void createTableWithDocuments() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, doc text, projection text, s text static, PRIMARY KEY (k, c))");
        execute("INSERT INTO %s (k, c, doc, projection, s) VALUES (1, 1, ?, ?, ?)",
                "{\"a\": 1.0, \"b\": [1, 2]}", "{\"a\": 1}", "{\"a\": 5, \"b\": 6}");
        execute("INSERT INTO %s (k, c, doc, projection) VALUES (1, 2, ?, ?)", "{\"a\": 2}", "{\"a\": 0}");
        execute("INSERT INTO %s (k, c, doc, projection) VALUES (1, 3, null, '{}')");
        execute("INSERT INTO %s (k, c, doc, projection) VALUES (1, 4, '', '{}')");
    }

    public static void countParsedProjection()
    {
        parsedProjections.incrementAndGet();
    }

    private void assertInvalid(String message, String query, Object... values)
    {
        assertThatThrownBy(() -> executeNet(query, values))
        .as(query).isInstanceOf(InvalidQueryException.class).hasMessageContaining(message);
    }

    @Test
    public void testLiteralAndBoundProjection() throws Throwable
    {
        assertRowsNet(executeNet("SELECT c, json_project(doc, '{\"a\": 1}') FROM %s"),
                      row(1, "{\"a\":1.0}"), row(2, "{\"a\":2}"), row(3, null), row(4, null));
        assertRowsNet(executeNet("SELECT json_project(doc, ?), doc FROM %s WHERE k = 1 AND c = 1", "{\"a\": 0}"),
                      row("{\"b\":[1,2]}", "{\"a\": 1.0, \"b\": [1, 2]}"));
        assertRowsNet(executeNet("SELECT json_project(doc, :p) AS part, json_project(s, '{\"b\": 1}') FROM %s LIMIT 1",
                                 "{\"b\": {\"$slice\": -1}, \"a\": 0}"),
                      row("{\"b\":[2]}", "{\"b\":6}"));
        // a projection for each row
        assertRowsNet(executeNet("SELECT c, json_project(doc, projection) FROM %s LIMIT 2"),
                      row(1, "{\"a\":1.0}"), row(2, "{}"));
        // inside and around other functions
        assertRowsNet(executeNet("SELECT json_project(json_project(doc, '{\"a\": 0}'), '{\"b\": {\"$slice\": 1}}') " +
                                 "FROM %s LIMIT 1"),
                      row("{\"b\":[1]}"));
        assertRowsNet(executeNet("SELECT json_project('{\"a\": 1, \"b\": 2}', '{\"b\": 1}') FROM %s LIMIT 1"),
                      row("{\"b\":2}"));
    }

    @Test
    public void testInvalidProjection() throws Throwable
    {
        assertInvalid("Function system.json_project: invalid projection: The value is neither a number nor a boolean at path 'a'",
                      "SELECT json_project(doc, ?) FROM %s", "{\"a\": \"x\"}");
        // also when there is no row
        assertInvalid("invalid projection", "SELECT json_project(doc, ?) FROM %s WHERE k = 9", "[]");
        assertInvalid("requires a non-null projection", "SELECT json_project(doc, ?) FROM %s", new Object[]{ null });
        assertInvalidMessage("Invalid unset value", "SELECT json_project(doc, ?) FROM %s", unset());
    }

    @Test
    public void testInvalidLiteralIsRefusedWhenPrepared() throws Throwable
    {
        for (String projection : new String[]{ "'{\"a\": \"x\"}'", "(text) '[]'", "null" })
        {
            for (String selected : new String[]{ "json_project(doc, " + projection + ")",
                                                 "k, json_project(json_project(doc, " + projection + "), '{}')" })
                assertThatThrownBy(() -> prepare("SELECT " + selected + " FROM %s"))
                .as(selected).isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("Function system.json_project");
        }
        prepare("SELECT json_project(doc, '{\"a\": 1}'), json_project(doc, ?) FROM %s");
    }

    @Test
    public void testInvalidDocument() throws Throwable
    {
        execute("INSERT INTO %s (k, c, doc) VALUES (2, 1, '{\"a\": 1')");
        execute("INSERT INTO %s (k, c, doc) VALUES (3, 1, '[1]')");
        assertInvalid("Function system.json_project: invalid document: The text is not valid JSON, at line 1",
                      "SELECT json_project(doc, '{}') FROM %s WHERE k = 2");
        assertInvalid("invalid document: The root of the JSON is not an object",
                      "SELECT json_project(doc, '{}') FROM %s WHERE k = 3");
    }

    @Test
    public void testArguments()
    {
        assertInvalid("Invalid number of arguments", "SELECT json_project(doc) FROM %s");
        assertInvalid("Type error", "SELECT json_project(k, '{}') FROM %s");
    }

    @Test
    public void testOtherStatements() throws Throwable
    {
        assertInvalid("SELECT DISTINCT queries must only request partition key columns",
                      "SELECT DISTINCT json_project(doc, '{}') FROM %s");
        assertRowsNet(executeNet("SELECT DISTINCT k, json_project(s, '{\"a\": 1}') FROM %s"), row(1, "{\"a\":5}"));
        assertRowsNet(executeNet("SELECT count(json_project(doc, '{}')), max(json_project(doc, '{\"a\": 1}')) FROM %s"),
                      row(2L, "{\"a\":2}"));
        assertRowsNet(executeNet("SELECT k, json_project(doc, '{\"a\": 1}') FROM %s GROUP BY k"), row(1, "{\"a\":1.0}"));
        execute("INSERT INTO %s (k, c, doc) VALUES (4, 4, json_project(?, '{\"a\": 1}'))", "{\"a\": 1, \"b\": 2}");
        assertRows(execute("SELECT doc FROM %s WHERE k = 4"), row("{\"a\":1}"));
        assertRowsNet(executeNet("SELECT JSON json_project(doc, '{\"a\": 1}') AS part FROM %s WHERE k = 4"),
                      row("{\"part\": \"{\\\"a\\\":1}\"}"));
        createTable("CREATE TABLE %s (k int, doc text, PRIMARY KEY (k, doc))");
        assertInvalid("Only monotonic functions are supported in the GROUP BY clause",
                      "SELECT k FROM %s GROUP BY k, json_project(doc, '{}')");
    }

    @Test
    @BMRule(name = "count the parsed projections",
            targetClass = "org.apache.cassandra.index.json.model.DocumentProjection",
            targetMethod = "parse",
            action = "org.apache.cassandra.cql3.functions.JsonProjectTest.countParsedProjection()")
    public void testProjectionIsNotParsedForEachRow() throws Throwable
    {
        for (int c = 0; c < 100; c++)
            execute("INSERT INTO %s (k, c, doc) VALUES (5, ?, '{\"a\": 1, \"b\": 2}')", c);

        PreparedStatement bound = sessionNet().prepare(formatQuery("SELECT json_project(doc, ?) FROM %s WHERE k = 5 LIMIT ?"));
        PreparedStatement literal = sessionNet().prepare(formatQuery("SELECT json_project(doc, '{\"a\": 1}') FROM %s " +
                                                                     "WHERE k = 5 LIMIT ?"));
        parsedProjections.set(0);
        assertRows(sessionNet().execute(bound.bind("{\"a\": 1}", 100)));
        assertThat(parsedProjections.get()).isEqualTo(1);
        assertRows(sessionNet().execute(literal.bind(100)));
        assertThat(parsedProjections.get()).isEqualTo(2);
    }

    private static void assertRows(ResultSet rows)
    {
        int count = 0;
        for (Row row : rows)
        {
            assertThat(row.getString(0)).isEqualTo("{\"a\":1}");
            count++;
        }
        assertThat(count).isEqualTo(100);
    }

    @Test
    public void testConcurrentExecutionsOfOneStatement() throws Throwable
    {
        PreparedStatement statement = sessionNet().prepare(formatQuery("SELECT json_project(doc, ?) FROM %s " +
                                                                       "WHERE k = 1 AND c = 1"));
        List<ResultSetFuture> results = new ArrayList<>();
        for (int i = 0; i < 200; i++)
            results.add(sessionNet().executeAsync(statement.bind(i % 2 == 0 ? "{\"a\": 1}" : "{\"a\": 0}")));
        for (int i = 0; i < results.size(); i++)
            assertRowsNet(results.get(i).getUninterruptibly(), row(i % 2 == 0 ? "{\"a\":1.0}" : "{\"b\":[1,2]}"));
    }

    @Test
    public void testUserFunctionOfTheSameName() throws Throwable
    {
        String function = KEYSPACE + ".json_project";
        createFunctionOverload(function, "text, text",
                               "CREATE FUNCTION %s(a text, b text) CALLED ON NULL INPUT RETURNS text LANGUAGE java " +
                               "AS 'return \"user\";'");
        String where = " FROM %s WHERE k = 1 AND c = 1";
        assertInvalid("Ambiguous call to function json_project", "SELECT json_project(doc, '{\"a\": 1}')" + where);
        assertInvalid("Ambiguous call to function json_project", "SELECT json_project(doc, ?)" + where, "{\"a\": 1}");
        // the name of the keyspace tells which one
        assertRowsNet(executeNet("SELECT system.json_project(doc, '{\"a\": 1}'), " + function + "(doc, ?)" + where,
                                 "{\"a\": 1}"),
                      row("{\"a\":1.0}", "user"));
        schemaChange("DROP FUNCTION " + function + "(text, text)");
        assertRowsNet(executeNet("SELECT json_project(doc, '{\"a\": 1}')" + where), row("{\"a\":1.0}"));
    }

    @Test
    public void testPaging() throws Throwable
    {
        for (int c = 0; c < 25; c++)
            execute("INSERT INTO %s (k, c, doc) VALUES (6, ?, ?)", c, "{\"a\": " + c + ", \"b\": 0}");
        ResultSet rows = sessionNet().execute(new SimpleStatement(formatQuery("SELECT json_project(doc, ?) FROM %s " +
                                                                              "WHERE k = 6 LIMIT 23"),
                                                                  "{\"a\": 1}").setFetchSize(10));
        int count = 0;
        for (Row row : rows)
            assertThat(row.getString(0)).isEqualTo("{\"a\":" + count++ + '}');
        assertThat(count).isEqualTo(23);
    }
}
