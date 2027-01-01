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

package org.apache.cassandra.index.json.read;

import java.util.List;
import java.util.concurrent.TimeUnit;

import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Statements with an expression of the document index that select a part of the document.
 */
public class ProjectionQueryTest extends CQLTester
{
    private static final int ROWS = 30;
    private static final String EVEN = " FROM %s WHERE expr(docs, '{\"filter\": {\"even\": true}}')";
    private static final String BY_AGE = " FROM %s WHERE expr(docs, '{\"filter\": {\"even\": true}, " +
                                         "\"sort\": {\"age\": -1}}') LIMIT 3";
    private static final String BY_SCORE = " FROM %s WHERE expr(docs, '{\"sort\": {\"title\": \"hat\"}}') LIMIT 2";

    private StorageCompatibilityMode mode;
    private boolean allowCreate;

    @BeforeClass
    public static void setUpNetwork()
    {
        requireNetwork();
    }

    @Before
    public void createTableAndIndexes() throws Throwable
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        allowCreate = DatabaseDescriptor.getRawConfig().json_index.allow_create;
        DatabaseDescriptor.getRawConfig().json_index.allow_create = true;
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text, c int)");
        // before the index, whose build has every row: no query of the test depends on a refresh
        for (int k = 0; k < ROWS; k++)
        {
            execute("INSERT INTO %s (k, doc, c) VALUES (?, ?, ?)", k,
                    String.format("{\"_id\": %d, \"even\": %b, \"age\": %d, \"title\": \"%s\", \"$vector\": [%d]}",
                                  k, k % 2 == 0, k, k == 7 ? "hat" : "shoe", k), k);
        }
        createJsonIndex("docs", "'sort_paths': 'age'");
        createJsonIndex("words", "'path': 'title', 'index_analyzer': 'standard'");
    }

    @After
    public void restore()
    {
        DatabaseDescriptor.getRawConfig().json_index.allow_create = allowCreate;
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
    }

    private void createJsonIndex(String name, String options)
    {
        createIndexAsync("CREATE CUSTOM INDEX " + name + " ON %s (doc) USING 'JsonIndex' WITH OPTIONS = {" + options + '}');
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> getCurrentColumnFamilyStore().indexManager.isIndexQueryable(name));
    }

    private static String age(int k)
    {
        return "{\"age\":" + k + '}';
    }

    @Test
    public void testFilter() throws Throwable
    {
        // the document is read also when only its part is selected, and when nothing of it is
        for (String selected : List.of("json_project(doc, ?), k", "json_project(doc, ?), k, doc", "json_project(doc, ?), k, c"))
        {
            List<Row> rows = executeNet("SELECT " + selected + EVEN, "{\"_id\": 0, \"age\": 1}").all();
            assertThat(rows).hasSize(ROWS / 2);
            for (Row row : rows)
                assertThat(row.getString(0)).isEqualTo(age(row.getInt("k")));
        }
        ResultSet alone = executeNet("SELECT json_project(doc, '{\"even\": 1, \"_id\": 0}')" + EVEN);
        assertThat(alone.all()).hasSize(ROWS / 2).allMatch(row -> row.getString(0).equals("{\"even\":true}"));
        assertRowsNet(executeNet("SELECT json_project(doc, '{\"$vector\": 1, \"title\": 0}') FROM %s " +
                                 "WHERE k = 4 AND expr(docs, '{\"filter\": {\"even\": true}}')"),
                      row("{\"_id\":4,\"even\":true,\"age\":4,\"$vector\":[4]}"));
    }

    @Test
    public void testPaging()
    {
        ResultSet rows = sessionNet().execute(new SimpleStatement(formatQuery("SELECT json_project(doc, ?), k" + EVEN +
                                                                              " LIMIT 11"),
                                                                  "{\"_id\": 0, \"age\": 1}").setFetchSize(4));
        int count = 0;
        for (Row row : rows)
        {
            assertThat(row.getString(0)).isEqualTo(age(row.getInt("k")));
            count++;
        }
        assertThat(count).isEqualTo(11);
    }

    @Test
    public void testSort() throws Throwable
    {
        assertRowsNet(executeNet("SELECT json_project(doc, '{\"_id\": 0, \"age\": 1}')" + BY_AGE),
                      row(age(28)), row(age(26)), row(age(24)));
        assertRowsNet(executeNet("SELECT doc, json_project(doc, ?)" + BY_SCORE, "{\"_id\": 0, \"title\": 1}"),
                      row("{\"_id\": 7, \"even\": false, \"age\": 7, \"title\": \"hat\", \"$vector\": [7]}",
                          "{\"title\":\"hat\"}"));
    }

    @Test
    public void testScoreBesideTheProjection()
    {
        for (String selected : List.of("json_project(doc, ?), json_index_score(doc)",
                                       "json_project(doc, ?), doc, json_index_score(doc)"))
        {
            List<Row> rows = sessionNet().execute(formatQuery("SELECT " + selected + BY_SCORE),
                                                  "{\"_id\": 0, \"age\": 1}").all();
            assertThat(rows).hasSize(1);
            assertThat(rows.get(0).getString(0)).isEqualTo(age(7));
            assertThat(rows.get(0).getFloat("system.json_index_score(doc)")).isGreaterThan(0);
        }
    }

    @Test
    public void testRefusedStatements()
    {
        for (String[] refused : new String[][]{ { "SELECT DISTINCT json_project(doc, '{}')" + EVEN, "DISTINCT" },
                                                { "SELECT json_project(doc, '[]')" + EVEN, "invalid projection" },
                                                { "SELECT json_index_count(doc), json_project(doc, '{}')" + EVEN,
                                                  "json_index_count" } })
            assertThatThrownBy(() -> executeNet(refused[0]))
            .as(refused[0]).isInstanceOf(InvalidQueryException.class).hasMessageContaining(refused[1]);
    }
}
