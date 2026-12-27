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

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import com.datastax.driver.core.Row;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Statements on a table whose document index leaves some paths out.
 */
public class IndexedPathsQueryTest extends CQLTester
{
    private static final String INDEX = "docs";

    private StorageCompatibilityMode mode;
    private boolean allowCreate;
    private boolean skipValidation;

    @BeforeClass
    public static void requireDriver()
    {
        requireNetwork();
    }

    @Before
    public void allowIndexes()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        allowCreate = DatabaseDescriptor.getRawConfig().json_index.allow_create;
        skipValidation = DatabaseDescriptor.getRawConfig().json_index.skip_validation;
        DatabaseDescriptor.getRawConfig().json_index.allow_create = true;
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
    }

    @After
    public void restore()
    {
        DatabaseDescriptor.getRawConfig().json_index.allow_create = allowCreate;
        DatabaseDescriptor.getRawConfig().json_index.skip_validation = skipValidation;
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
    }

    private void createDocumentIndex(String options) throws Exception
    {
        createIndexAsync("CREATE CUSTOM INDEX " + INDEX + " ON %s (doc) USING 'JsonIndex' WITH OPTIONS = {" + options +
                         '}');
        awaitQueryable(INDEX);
    }

    private void awaitQueryable(String name) throws Exception
    {
        JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(name);
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions().until(() -> count("{}") >= 0);
    }

    private void write(int k, String json)
    {
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", k, json);
    }

    private static String where(String expression)
    {
        return " FROM %s WHERE expr(" + INDEX + ", '{\"refresh\": \"wait_for\", " + expression.replace('`', '"') +
               "}')";
    }

    private List<Integer> find(String expression)
    {
        List<Integer> keys = new ArrayList<>();
        for (Row row : executeNet("SELECT k" + where(expression) + " LIMIT 100"))
            keys.add(row.getInt("k"));
        return keys;
    }

    private List<Integer> filter(String filter)
    {
        return find("`filter`: " + filter);
    }

    private long count(String filter)
    {
        return executeNet("SELECT json_index_count(doc)" + where("`filter`: " + filter)).one().getLong(0);
    }

    private void assertRefused(String expression, String message)
    {
        assertThatThrownBy(() -> find(expression))
        .isInstanceOf(InvalidQueryException.class)
        .hasMessage("The expression of the JSON index " + INDEX + ": " + message);
    }

    @Test
    public void testFiltersCountsAndSorts() throws Throwable
    {
        createDocumentIndex("'excluded_paths': 'address.city, big', 'sort_paths': 'n, address'");
        String big = "[" + "1, ".repeat(1500) + "1]";
        write(1, "{\"n\": 3, \"address\": {\"street\": \"a\", \"city\": \"x\"}, \"big\": " + big + '}');
        write(2, "{\"n\": 1, \"address\": {\"street\": \"a\"}}");
        write(3, "{\"n\": 2, \"address\": {\"street\": \"b\", \"city\": \"x\"}}");
        write(4, "{\"n\": 4, \"address\": {\"city\": \"x\"}}");
        // the point reads and the counts compare what the finds do
        for (int flushed = 0; flushed < 2; flushed++)
        {
            assertThat(filter("{`address`: {`street`: `a`}}")).containsExactlyInAnyOrder(1, 2);
            assertThat(filter("{`address`: {`$in`: [{`street`: `b`}, {}]}}")).containsExactlyInAnyOrder(3, 4);
            assertThat(filter("{`address`: {`$ne`: {`street`: `a`}}}")).containsExactlyInAnyOrder(3, 4);
            assertThat(filter("{`_id`: 1, `address`: {`street`: `a`}}")).containsExactly(1);
            assertThat(filter("{`_id`: 3, `address`: {`street`: `a`}}")).isEmpty();
            assertThat(count("{`address`: {`street`: `a`}}")).isEqualTo(2);
            assertThat(count("{`address`: {}}")).isEqualTo(1);
            assertThat(find("`filter`: {`address`: {`street`: `a`}}, `sort`: {`n`: 1}")).containsExactly(2, 1);
            assertThat(find("`sort`: {`n`: -1}")).containsExactly(4, 1, 3, 2);
            assertThat(find("`sort`: {`address`: 1, `n`: 1}")).containsExactly(2, 3, 1, 4);
            flush();
        }

        assertRefused("`filter`: {`address.city`: `x`}", "Path that is not indexed, at path 'filter.address&.city'");
        assertRefused("`filter`: {`_id`: 1, `big`: {`$exists`: true}}",
                      "Path that is not indexed, at path 'filter.big'");
        assertRefused("`filter`: {`address`: {`street`: `a`, `city`: `x`}}",
                      "Member that is not indexed, at path 'filter.address.city'");
        assertRefused("`sort`: {`big`: 1}", "Path that is not indexed, at path 'sort.big'");
        assertThatThrownBy(() -> count("{`big`: 1}")).isInstanceOf(InvalidQueryException.class)
                                                     .hasMessageContaining("Path that is not indexed");
        assertThatThrownBy(() -> executeNet("INSERT INTO %s (k, doc) VALUES (5, '{\"other\": " + big + "}')"))
        .isInstanceOf(InvalidQueryException.class).hasMessageContaining("Array of 1501 elements, more than 1000");
    }

    /** By the terms of the members, by the rows at a path without them and by the matcher of a point read. */
    @Test
    public void testWildcardsAndMembers() throws Throwable
    {
        createDocumentIndex("'excluded_paths': 'm.secret, o.secret, s.t', 'value_paths': 'm'");
        write(1, "{\"m\": {\"a\": 1, \"secret\": 2}, \"o\": {\"a\": 1, \"secret\": 2}, \"s\": \"xay\"}");
        write(2, "{\"m\": {\"a\": 2}, \"o\": {\"a\": 2}, \"s\": {\"t\": \"xay\"}}");
        for (int flushed = 0; flushed < 2; flushed++)
        {
            assertThat(filter("{`m`: {`$hasValue`: 2}}")).containsExactly(2);
            assertThat(count("{`m`: {`$hasValue`: 2}}")).isEqualTo(1);
            assertThat(count("{`$not`: {`m`: {`$hasValue`: 2}}}")).isEqualTo(1);
            assertThat(filter("{`o`: {`$hasValue`: 2}}")).containsExactly(2);
            assertThat(filter("{`_id`: 1, `m`: {`$hasValue`: 2}}")).isEmpty();
            assertThat(filter("{`_id`: 1, `m`: {`$hasValue`: 1}}")).containsExactly(1);
            assertThat(filter("{`s`: {`$wildcard`: `*ay`}}")).containsExactly(1);
            assertThat(count("{`s`: {`$wildcard`: `*ay`}}")).isEqualTo(1);
            flush();
        }
        assertRefused("`filter`: {`s.t`: {`$wildcard`: `x*`}}", "Path that is not indexed, at path 'filter.s&.t'");
        assertRefused("`filter`: {`m.secret`: {`$hasValue`: 2}}",
                      "Path that is not indexed, at path 'filter.m&.secret'");
    }

    /** The index cannot decide on a document over its limits, so a count and a find compare the row. */
    @Test
    public void testDocumentsThatTheIndexCannotDecide() throws Throwable
    {
        createDocumentIndex("'excluded_paths': 'a.secret', 'max_depth': '2'");
        DatabaseDescriptor.getRawConfig().json_index.skip_validation = true;
        StringBuilder deep = new StringBuilder();
        for (int i = 0; i < 200; i++)
            deep.append(", \"p").append(i).append("\": [[[1]]]");
        write(1, "{\"a\": {\"x\": 1, \"secret\": 5}" + deep + '}');
        write(2, "{\"a\": {\"x\": 2, \"secret\": 5}" + deep + '}');
        write(3, "{\"a\": {\"x\": 1, \"secret\": [[[[5]]]]}}");
        assertThat(count("{`a`: {`x`: 1}}")).isEqualTo(2);
        assertThat(filter("{`a`: {`x`: 1}}")).containsExactlyInAnyOrder(1, 3);
        assertThat(filter("{`a`: {`$nin`: [{`x`: 1}]}}")).containsExactly(2);
    }

    @Test
    public void testOnlySomePaths() throws Throwable
    {
        createDocumentIndex("'indexed_paths': '_id, name, value.a'");
        write(1, "{\"name\": \"x\", \"value\": {\"a\": {\"b\": 1}, \"c\": 2}, " +
                 "\"other\": [" + "1, ".repeat(1009) + "1]}");
        write(2, "{\"name\": \"y\", \"value\": 5}");
        assertThat(filter("{`name`: `x`}")).containsExactly(1);
        assertThat(filter("{`value.a`: {`b`: 1}}")).containsExactly(1);
        assertThat(filter("{`value.a`: {`$exists`: false}}")).containsExactly(2);
        assertThat(filter("{`_id`: {`$gt`: 1}}")).containsExactly(2);
        assertRefused("`filter`: {`value`: 5}", "Path that is not indexed, at path 'filter.value'");
        assertRefused("`filter`: {`other`: 1}", "Path that is not indexed, at path 'filter.other'");
    }

    @Test
    public void testOnlySomePositions() throws Throwable
    {
        createDocumentIndex("'indexed_paths': 'tags.0, deep.1.a'");
        write(1, "{\"tags\": [\"x\", \"y\"], \"deep\": [0, {\"a\": {\"$date\": 5}, \"b\": 1}]}");
        write(2, "{\"tags\": {\"0\": \"x\", \"1\": \"y\"}, \"deep\": {\"1\": {\"a\": 1}}}");
        write(3, "{\"tags\": [{\"a\": 1, \"b\": [2]}, \"x\"], \"deep\": [{\"a\": 1}]}");
        write(4, "{\"tags\": [{\"$date\": 5}]}");
        write(5, "{\"tags\": \"x\"}");
        // the finds, the counts and the point reads
        for (int flushed = 0; flushed < 2; flushed++)
        {
            assertThat(filter("{`tags.0`: `x`}")).containsExactlyInAnyOrder(1, 2);
            assertThat(count("{`tags.0`: `x`}")).isEqualTo(2);
            assertThat(filter("{`_id`: 1, `tags.0`: `x`}")).containsExactly(1);
            assertThat(filter("{`tags.0`: {`$ne`: `x`}}")).containsExactlyInAnyOrder(3, 4, 5);
            assertThat(filter("{`tags.0`: {`$exists`: false}}")).containsExactly(5);
            assertThat(filter("{`tags.0`: {`a`: 1, `b`: [2]}}")).containsExactly(3);
            assertThat(filter("{`tags.0.a`: 1}")).containsExactly(3);
            assertThat(filter("{`tags.0.b`: {`$size`: 1}}")).containsExactly(3);
            assertThat(filter("{`tags.0`: {`$date`: 5}}")).containsExactly(4);
            assertThat(filter("{`deep.1.a`: {`$date`: 5}}")).containsExactly(1);
            assertThat(filter("{`deep.1.a`: {`$exists`: true}}")).containsExactlyInAnyOrder(1, 2);
            flush();
        }
        assertRefused("`filter`: {`tags`: [`x`, `y`]}", "Path that is not indexed, at path 'filter.tags'");
        assertRefused("`filter`: {`tags.1`: `y`}", "Path that is not indexed, at path 'filter.tags&.1'");
        assertRefused("`filter`: {`deep.1.b`: 1}", "Path that is not indexed, at path 'filter.deep&.1&.b'");
        assertRefused("`filter`: {`deep.0.a`: 1}", "Path that is not indexed, at path 'filter.deep&.0&.a'");
    }

    /** Created on rows that the table has, on a path with an excluded member. */
    @Test
    public void testPathIndex() throws Throwable
    {
        createDocumentIndex("'excluded_paths': 'a.secret'");
        for (int k = 0; k < 10; k++)
            write(k, "{\"a\": {\"n\": " + -k + ", \"secret\": 1}}");
        assertThatThrownBy(() -> createPathIndex("secrets", "a.secret"))
        .hasStackTraceContaining("The option path has the path 'a.secret', which the option excluded_paths leaves " +
                                 "out of the index");
        createPathIndex("by_n", "a.n");
        Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                  .untilAsserted(() -> assertThat(find("`sort`: {`a.n`: 1}")).hasSize(10));
        assertThat(find("`filter`: {`a`: {`$in`: [{`n`: -3}, {`n`: -7}]}}, `sort`: {`a.n`: 1}")).containsExactly(7, 3);
    }

    private void createPathIndex(String name, String path) throws Throwable
    {
        executeNet("CREATE CUSTOM INDEX " + name + " ON %s (doc) USING 'JsonIndex' WITH OPTIONS = {'path': '" + path +
                   "', 'sortable': 'true'}");
    }
}
