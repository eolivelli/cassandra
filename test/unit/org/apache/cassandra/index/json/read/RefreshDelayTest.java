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

import java.time.Duration;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import org.awaitility.Awaitility;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * How long after a write the queries that do not wait for a refresh see it, with the default settings and the timer of
 * the node. {@code RefreshSchedulerTest} has the exact ticks.
 */
public class RefreshDelayTest extends CQLTester
{
    private static final int ROUNDS = 6;
    /** For a slow machine, beyond the interval; far below the greatest interval. */
    private static final Duration MARGIN = Duration.ofSeconds(20);
    private static final String SORT = ", \"sort\": {\"age\": 1}";
    private static final String WAIT = ", \"refresh\": \"wait_for\"";

    private StorageCompatibilityMode mode;
    private boolean allowCreate;
    private int written;

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization(() -> {
            Config config = DatabaseDescriptor.loadConfig();
            // so that a write that has to wait for it is not seen in time
            config.json_index.refresh_max_interval_ms = (int) TimeUnit.HOURS.toMillis(1);
            return config;
        });
        CQLTester.setUpClass();
        requireNetwork();
    }

    private static JsonIndexOptions settings()
    {
        return DatabaseDescriptor.getRawConfig().json_index;
    }

    @Before
    public void createTableAndIndex() throws Throwable
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        allowCreate = settings().allow_create;
        settings().allow_create = true;
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        createIndexAsync("CREATE CUSTOM INDEX " + indexName() + " ON %s (doc) USING 'JsonIndex' " +
                         "WITH OPTIONS = {'sort_paths': 'age'}");
        JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(indexName());
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> getCurrentColumnFamilyStore().indexManager.isIndexQueryable(index));
    }

    @After
    public void restore()
    {
        settings().allow_create = allowCreate;
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
    }

    private String indexName()
    {
        return currentTable() + "_doc";
    }

    private void write(String name, int rows)
    {
        for (int i = 0; i < rows; i++)
            executeNet("INSERT INTO %s (k, doc) VALUES (" + written++ + ", '{\"name\": \"" + name + "\", \"age\": " +
                       i + "}')");
    }

    /** @return the rows with the name that a query sees now */
    private int visible(String name, String rest)
    {
        String expression = "{\"filter\": {\"name\": \"" + name + "\"}" + rest + '}';
        return executeNet("SELECT k FROM %s WHERE expr(" + indexName() + ", '" + expression + "') LIMIT 100")
               .all().size();
    }

    private void assertVisibleInTime(String name, int rows)
    {
        Awaitility.await().atMost(Duration.ofMillis(settings().refresh_interval_ms).plus(MARGIN))
                  .pollDelay(Duration.ZERO).pollInterval(Duration.ofMillis(10))
                  .until(() -> visible(name, SORT) == rows && visible(name, "") == rows);
    }

    @Test
    public void testFewWritesAreVisibleAfterAnInterval()
    {
        for (int round = 0; round < ROUNDS; round++)
        {
            int rows = round % 2 == 0 ? 1 : 60;
            write("idle" + round, rows);
            assertVisibleInTime("idle" + round, rows);
        }
    }

    /** A read that waits sees the writes before it, as do the queries after it; its refresh does not delay the next. */
    @Test
    public void testWritesAfterAReadThatWaitsAreVisibleAfterAnInterval()
    {
        for (int round = 0; round < ROUNDS; round++)
        {
            write("before" + round, 60);
            assertThat(visible("before" + round, WAIT)).isEqualTo(60);
            assertThat(visible("before" + round, SORT)).isEqualTo(60);
            assertThat(visible("before" + round, "")).isEqualTo(60);
            write("after" + round, 1);
            assertVisibleInTime("after" + round, 1);
        }
    }
}
