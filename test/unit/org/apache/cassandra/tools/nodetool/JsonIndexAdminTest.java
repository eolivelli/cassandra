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

package org.apache.cassandra.tools.nodetool;

import java.util.concurrent.TimeUnit;

import org.junit.BeforeClass;
import org.junit.Test;

import org.awaitility.Awaitility;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.tools.ToolRunner.ToolResult;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.tools.ToolRunner.invokeNodetool;
import static org.assertj.core.api.Assertions.assertThat;

public class JsonIndexAdminTest extends CQLTester
{
    @BeforeClass
    public static void setup() throws Exception
    {
        requireNetwork();
        startJMXServer();
    }

    private static JsonIndexOptions options()
    {
        return DatabaseDescriptor.getRawConfig().json_index;
    }

    private static String run(String... args)
    {
        ToolResult result = invokeNodetool(command(args));
        result.assertOnCleanExit();
        return result.getStdout();
    }

    private static void assertRefused(String message, String... args)
    {
        ToolResult result = invokeNodetool(command(args));
        assertThat(result.getExitCode()).isEqualTo(1);
        assertThat(result.getStdout()).contains("nodetool: " + message);
    }

    private static String[] command(String... args)
    {
        String[] command = new String[args.length + 1];
        command[0] = "json_index";
        System.arraycopy(args, 0, command, 1, args.length);
        return command;
    }

    @Test
    public void testSetGetAndReset()
    {
        int start = options().max_in_values;
        try
        {
            assertThat(run("set", "max_in_values", "77"))
            .isEqualToIgnoringNewLines("max_in_values was " + start + " and is 77 on this node until it stops");
            assertThat(options().max_in_values).isEqualTo(77);
            assertThat(run("get", "max_in_values"))
            .containsPattern("setting +value +origin +value at start +change")
            .containsPattern("max_in_values +77 +runtime +" + start + " +runtime");
            assertThat(run("set", "max_in_values", "--reset")).contains("is " + start + " on this node");
            assertThat(options().max_in_values).isEqualTo(start);
            run("set", "max_in_values", "78");
            run("set", "--reset", "max_in_values");
            assertThat(options().max_in_values).isEqualTo(start);
        }
        finally
        {
            options().max_in_values = start;
        }
        assertThat(run("get")).containsPattern("max_in_values +" + start + " +(default|yaml)")
                              .containsPattern("purge_interval .* no effect in this release");
    }

    @Test
    public void testRefusals()
    {
        assertRefused("set takes a setting and a value", "set");
        assertRefused("set takes a setting and a value", "set", "max_in_values");
        assertRefused("set takes a setting and a value", "set", "max_in_values", "1", "--reset");
        assertRefused("get takes one setting at most", "get", "max_in_values", "build_share");
        assertRefused("status takes one table at most", "status", "a.b", "c.d");
        assertRefused("disable_reads takes one table at most", "disable_reads", "a.b", "c.d");
        assertRefused("enable_reads takes one table at most", "enable_reads", "a.b", "c.d");
        assertRefused("There is no table none.none", "disable_reads", "none.none");
        assertRefused("There is no table none.none", "enable_reads", "none.none");
        assertRefused("There is no setting json_index.none", "set", "none", "1");
        assertRefused("There is no setting json_index.none", "get", "none");
        assertRefused("json_index.queue_space is read at the start of the node", "set", "queue_space", "1GiB");
        assertRefused("json_index.max_in_values must be between 1 and 1000, but was 1001",
                      "set", "max_in_values", "1001");
        assertRefused("There is no table none.none", "status", "none.none");
    }

    @Test
    public void testStatusAndReads() throws Throwable
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        boolean allowCreate = options().allow_create;
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        options().allow_create = true;
        try
        {
            assertThat(run("status")).contains("There is no JSON index on this node");
            createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
            createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
            Awaitility.await().atMost(1, TimeUnit.MINUTES).untilAsserted(
                () -> assertThat(run("status", KEYSPACE + '.' + currentTable()))
                      .containsPattern("index_name +: docs").containsPattern("state +: built"));
            String table = KEYSPACE + '.' + currentTable();
            assertThat(run("disable_reads", table)).isEqualToIgnoringNewLines(table + ": reads disabled");
            assertThat(run("status", table)).containsPattern("queryable +: false");
            assertThat(run("disable_reads")).contains(table + ": reads disabled");
            assertThat(run("enable_reads", table)).isEqualToIgnoringNewLines(table + ": reads enabled");
            assertThat(run("enable_reads")).contains(table + ": reads enabled");
            assertThat(run("status", table)).containsPattern("queryable +: true");
            // without a command
            assertThat(run()).containsPattern("table_name +: " + currentTable());
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            options().allow_create = allowCreate;
        }
    }
}
