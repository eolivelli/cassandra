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

package org.apache.cassandra.index.json.status;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.awaitility.Awaitility;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.index.IndexBuildInProgressException;
import org.apache.cassandra.index.IndexNotAvailableException;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultPointRule;
import org.apache.cassandra.index.json.fault.FaultPoints;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.index.json.write.TableQueues;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The switch of the reads of an index on this node.
 */
@RunWith(BMUnitRunner.class)
@BMRules(rules = { @BMRule(name = "a file of a journal",
                           targetClass = "org.apache.cassandra.index.json.journal.JournalCopy",
                           targetMethod = "writeFile",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    DisabledReadsTest.WRITE_JOURNAL + "\")"),
                   @BMRule(name = "a sync of a journal",
                           targetClass = "org.apache.cassandra.index.json.journal.JournalCopy",
                           targetMethod = "sync",
                           targetLocation = "AT INVOKE force" + FaultPointRule.COMPILE,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    DisabledReadsTest.SYNC_JOURNAL + "\")") })
public class DisabledReadsTest extends CQLTester
{
    static final String WRITE_JOURNAL = "file of a journal";
    static final String SYNC_JOURNAL = "sync of a journal";

    @Rule
    public FaultRule faults = new FaultRule();

    private final JsonIndexOperationsMBean operations = JsonIndexOperations.instance;

    private StorageCompatibilityMode mode;
    private boolean allowCreate;

    @Before
    public void allowCreate()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        allowCreate = options().allow_create;
        options().allow_create = true;
    }

    @After
    public void restore()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        options().allow_create = allowCreate;
    }

    private static JsonIndexOptions options()
    {
        return DatabaseDescriptor.getRawConfig().json_index;
    }

    private void createIndexedTable() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        createIndexAsync("CREATE CUSTOM INDEX " + index() + " ON %s (doc) USING 'JsonIndex'");
        execute("INSERT INTO %s (k, doc) VALUES (1, '{\"a\":1}')");
        awaitRows(1);
    }

    private String index()
    {
        return "docs_" + currentTable();
    }

    private String table()
    {
        return KEYSPACE + '.' + currentTable();
    }

    private int rows() throws Throwable
    {
        return execute("SELECT k FROM %s WHERE expr(" + index() + ", '{\"filter\": {\"a\": 1}}')").size();
    }

    private void awaitRows(int count)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions().untilAsserted(() -> {
            try
            {
                assertThat(rows()).isEqualTo(count);
            }
            catch (Throwable t)
            {
                throw new AssertionError(t);
            }
        });
    }

    private Map<String, String> status()
    {
        return operations.status(table()).get(0);
    }

    private void assertDisabled()
    {
        assertThatThrownBy(this::rows).isInstanceOf(IndexBuildInProgressException.class);
        Map<String, String> status = status();
        assertThat(status).containsEntry("queryable", "false").containsEntry("state", "reads disabled");
        assertThat(status.get("reason")).matches("reads disabled by an operator since 20\\S+Z");
        // for the other nodes
        assertThat(status.get("nodes")).contains("=building").doesNotContain("failed");
    }

    @Test
    public void testDisabledReadsAreRefusedAndTheWritesIndexed() throws Throwable
    {
        createIndexedTable();
        assertThat(operations.disableReads(table())).containsExactly(table() + ": reads disabled");
        assertDisabled();
        execute("INSERT INTO %s (k, doc) VALUES (2, '{\"a\":1}')");
        flush();
        // again: since the first time
        String since = status().get("reason");
        assertThat(operations.disableReads(table())).containsExactly(table() + ": reads disabled");
        assertDisabled();
        assertThat(status()).containsEntry("reason", since);

        assertThat(operations.enableReads(table())).containsExactly(table() + ": reads enabled");
        assertThat(status()).containsEntry("queryable", "true").doesNotContainKey("reason");
        awaitRows(2);
        assertThat(operations.enableReads(table())).containsExactly(table() + ": reads enabled");
        awaitRows(2);
    }

    /** What empties the shards and builds them again does not serve them. */
    @Test
    public void testReadsStayDisabledAfterATruncateAndARebuild() throws Throwable
    {
        createIndexedTable();
        operations.disableReads(table());
        getCurrentColumnFamilyStore().truncateBlocking();
        assertDisabled();
        execute("INSERT INTO %s (k, doc) VALUES (3, '{\"a\":1}')");
        flush();
        ((JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(index())).rebuild()
                                                                                       .get(1, TimeUnit.MINUTES);
        assertDisabled();
        operations.enableReads(table());
        awaitRows(1);
    }

    @Test
    public void testAnIndexCreatedAgainServes() throws Throwable
    {
        createIndexedTable();
        operations.disableReads(table());
        dropIndex("DROP INDEX %s." + index());
        createIndexAsync("CREATE CUSTOM INDEX " + index() + " ON %s (doc) USING 'JsonIndex'");
        awaitRows(1);
    }

    @Test
    public void testAllTables() throws Throwable
    {
        createIndexedTable();
        String first = table();
        createIndexedTable();
        assertThat(operations.disableReads(null)).contains(first + ": reads disabled", table() + ": reads disabled");
        assertDisabled();
        assertThat(operations.status(first).get(0)).containsEntry("queryable", "false");
        assertThat(operations.enableReads(null)).contains(first + ": reads enabled", table() + ": reads enabled");
        awaitRows(1);
        assertThat(operations.status(first).get(0)).containsEntry("queryable", "true");
    }

    /** The reads are refused all the same, and the command says that a restart may enable them. */
    @Test
    public void testAJournalThatCannotBeWritten() throws Throwable
    {
        createIndexedTable();
        try (Fault write = FaultPoints.fail(WRITE_JOURNAL, () -> new IOException("Input/output error"));
             Fault sync = FaultPoints.fail(SYNC_JOURNAL, () -> new IOException("Input/output error")))
        {
            assertThat(operations.disableReads(table())).hasSize(1).first().asString()
                                                        .contains("reads disabled, but it is not recorded yet");
            // failed, for the journal
            assertThatThrownBy(this::rows).isInstanceOf(IndexNotAvailableException.class);
            assertThatThrownBy(() -> operations.enableReads(table()))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining(table() + ": failed: ").hasMessageContaining("the reads stay disabled");
            write.awaitHit();
        }
        // its files are tried again
        Awaitility.await().atMost(1, TimeUnit.MINUTES).untilAsserted(this::assertDisabled);
        Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                  .until(() -> operations.enableReads(table()).size() == 1);
        awaitRows(1);
    }

    /** An index that has failed says that its reads are disabled too, until they are enabled. */
    @Test
    public void testReadsDisabledOfAFailedIndex() throws Throwable
    {
        createIndexedTable();
        operations.disableReads(table());
        JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(index());
        index.lifecycle().shards().queues().queues().iterator().next().fail(new IllegalStateException("broken"));
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> status().get("state").equals("failed"));
        assertThat(status().get("reason")).contains("broken")
                                         .matches(".*; reads disabled by an operator since 20\\S+Z");

        assertThat(operations.enableReads(table())).hasSize(1).first().asString()
        .contains("reads enabled, but the index cannot be queried yet: failed: ").contains("broken")
        .doesNotContain("reads disabled");
        assertThat(status()).containsEntry("state", "failed");
        assertThat(status().get("reason")).doesNotContain("reads disabled");

        operations.disableReads(table());
        assertThat(status()).containsEntry("state", "failed");
        assertThat(status().get("reason")).contains("; reads disabled by an operator since ");
    }

    /** The losses are told beside the switch, count for the admission as ever, and are built meanwhile. */
    @Test
    public void testWritesDroppedWhileTheReadsAreDisabled() throws Throwable
    {
        createIndexedTable();
        JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(index());
        TableQueues queues = index.lifecycle().shards().queues();
        assertThat(operations.disableReads(table())).hasSize(1);
        assertThat(queues.queues()).allMatch(queue -> !queue.missesWrites());
        long epoch = queues.epochOf(getCurrentColumnFamilyStore().getTracker().getView().getCurrentMemtable());
        for (ShardQueue queue : queues.queues())
            queue.gap(epoch);
        execute("INSERT INTO %s (k, doc) VALUES (2, '{\"a\":1}')");
        assertThat(queues.queues()).anyMatch(ShardQueue::missesWrites);
        assertThat(status()).containsEntry("state", "reads disabled").containsEntry("queryable", "false");
        assertThat(status().get("reason")).matches("reads disabled by an operator since 20\\S+Z\\. .*")
                                         .contains("1 writes of the table were dropped");
        flush();
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> queues.queues().stream().noneMatch(ShardQueue::missesWrites));
        Awaitility.await().atMost(1, TimeUnit.MINUTES).untilAsserted(this::assertDisabled);
        operations.enableReads(table());
        awaitRows(2);
    }

    /** The shards that open refuse the reads that were disabled before, and record it. */
    @Test
    public void testReadsDisabledWhileTheIndexOpens() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        execute("INSERT INTO %s (k, doc) VALUES (1, '{\"a\":1}')");
        try (Fault write = FaultPoints.stop(WRITE_JOURNAL))
        {
            createIndexAsync("CREATE CUSTOM INDEX " + index() + " ON %s (doc) USING 'JsonIndex'");
            write.awaitHit();
            assertThat(operations.disableReads(table())).hasSize(1).first().asString()
                                                        .contains("reads disabled, but it is not recorded yet");
            assertDisabled();
            assertThatThrownBy(() -> operations.enableReads(table()))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("has no open shard on this node")
            .hasMessageContaining("run the command again once it is open");
        }
        ((JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(index())).lifecycle().initialization()
                                                                                       .get(1, TimeUnit.MINUTES);
        assertDisabled();
        try (Fault write = FaultPoints.fail(WRITE_JOURNAL, () -> new IOException("Input/output error"));
             Fault sync = FaultPoints.fail(SYNC_JOURNAL, () -> new IOException("Input/output error")))
        {
            // it writes only what the journal has
            assertThatThrownBy(() -> operations.enableReads(table())).hasMessageContaining("the reads stay disabled");
            write.awaitHit();
        }
        Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                  .until(() -> operations.enableReads(table()).size() == 1);
        awaitRows(1);
    }

    /** One that fails does not keep the others from being switched. */
    @Test
    public void testAnIndexWithoutShards() throws Throwable
    {
        createIndexedTable();
        String served = table();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        try (Fault write = FaultPoints.fail(WRITE_JOURNAL, () -> new IOException("Input/output error")))
        {
            createIndexAsync("CREATE CUSTOM INDEX " + index() + " ON %s (doc) USING 'JsonIndex'");
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> status().get("state").equals("failed"));
        }
        assertThat(operations.disableReads(null)).contains(served + ": reads disabled")
                                                 .anyMatch(line -> line.startsWith(table() + ": reads disabled, but"));
        assertThat(status()).containsEntry("state", "failed");
        assertThat(operations.status(served).get(0)).containsEntry("queryable", "false");
        for (String name : new String[]{ table(), null })
            assertThatThrownBy(() -> operations.enableReads(name))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining(table() + ": failed: The index " + index() + " has no open shard on this node");
        assertThat(operations.status(served).get(0)).containsEntry("queryable", "true");

        // the refusal goes with the index
        dropIndex("DROP INDEX %s." + index());
        execute("INSERT INTO %s (k, doc) VALUES (1, '{\"a\":1}')");
        createIndexAsync("CREATE CUSTOM INDEX " + index() + " ON %s (doc) USING 'JsonIndex'");
        awaitRows(1);
    }
}
