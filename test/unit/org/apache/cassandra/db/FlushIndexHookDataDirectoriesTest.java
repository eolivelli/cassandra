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

package org.apache.cassandra.db;

import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.LifecycleTransactionIndexHookTest.HookGroup;
import org.apache.cassandra.db.lifecycle.LifecycleTransactionIndexHookTest.HookIndex;
import org.apache.cassandra.dht.BootStrapper;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultPointRule;
import org.apache.cassandra.index.json.fault.FaultPoints;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;
import org.assertj.core.api.Assertions;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Tests the call that tells the index groups of a flush when the table has two data directories: the flush writes one
 * sstable in each, and tells the groups once of both.
 */
@RunWith(BMUnitRunner.class)
@BMRules(rules = { @BMRule(name = "the hook",
                           targetClass = "org.apache.cassandra.index.SecondaryIndexManager",
                           targetMethod = "onSSTablesCommitting",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           condition = "$0.baseCfs.getKeyspaceName().equals(\"" + CQLTester.KEYSPACE + "\")",
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" + FlushIndexHookDataDirectoriesTest.HOOK + "\")"),
                   @BMRule(name = "the commit of the writer of the second data directory",
                           targetClass = "org.apache.cassandra.io.sstable.SSTableMultiWriter",
                           isInterface = true,
                           targetMethod = "commit",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           condition = "callerEquals(\"flushMemtable\") && $0.getFilename().contains(\"-" +
                                       FlushIndexHookDataDirectoriesTest.SECOND + "/" + CQLTester.KEYSPACE + "/\")",
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" + FlushIndexHookDataDirectoriesTest.SECOND_COMMIT + "\")") })
public class FlushIndexHookDataDirectoriesTest extends CQLTester
{
    static final String HOOK = "the commit hook of the test keyspace";
    static final String SECOND = "second";
    static final String SECOND_COMMIT = "the commit of the writer of the second data directory";

    @Rule
    public FaultRule faultRule = new FaultRule();

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization(() -> {
            Config config = DatabaseDescriptor.loadConfig();
            String first = config.data_file_directories[0];
            config.data_file_directories = new String[]{ first, first + '-' + SECOND };
            return config;
        });
        prePrepareServer();
        prepareServer();
        // the disks of a table are split by the tokens of the node
        TokenMetadata tokens = StorageService.instance.getTokenMetadata();
        tokens.clearUnsafe();
        tokens.updateNormalTokens(BootStrapper.getRandomTokens(tokens, 16), FBUtilities.getBroadcastAddressAndPort());
    }

    @Test
    public void flushTellsOnceOfTheSSTablesOfEveryDirectory()
    {
        HookGroup group = createIndexedTable();
        writeRows(1000);
        try (Fault hook = FaultPoints.delay(HOOK, 0).mayBeMissed())
        {
            flush();
            assertEquals(1, hook.hits());
        }
        Set<SSTableReader> live = ImmutableSet.copyOf(getCurrentColumnFamilyStore().getLiveSSTables());
        assertEquals(2, directories(live).size());
        List<Object> call = Iterables.getOnlyElement(group.calls.to("onSSTablesCommitting"));
        assertEquals(OperationType.FLUSH, call.get(1));
        assertEquals(live, ImmutableSet.copyOf((Collection<?>) call.get(4)));
        assertEquals(List.of(), group.unexpectedAtTheCall);
    }

    @Test
    public void failureOfTheSecondWriterTellsTheAbort()
    {
        HookGroup group = createIndexedTable();
        writeRows(1000);
        try (Fault commit = FaultPoints.fail(SECOND_COMMIT, () -> new IllegalStateException("second writer failed")))
        {
            Assertions.assertThatThrownBy(this::flush).hasStackTraceContaining("second writer failed");
            assertEquals(1, commit.hits());
        }
        List<Object> call = Iterables.getOnlyElement(group.calls.to("onSSTablesCommitting"));
        @SuppressWarnings("unchecked")
        Collection<SSTableReader> outputs = (Collection<SSTableReader>) call.get(4);
        assertEquals(2, directories(outputs).size());
        assertEquals(List.of(List.of(call.get(0))), group.calls.to("onTransactionAborted"));
        assertTrue(getCurrentColumnFamilyStore().getLiveSSTables().isEmpty());
        for (SSTableReader output : outputs)
            assertFalse(output.getDataFile().exists());
    }

    private HookGroup createIndexedTable()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        disableCompaction();
        createIndex(String.format("CREATE CUSTOM INDEX ON %%s(v) USING '%s'", HookIndex.class.getName()));
        return (HookGroup) Iterables.getOnlyElement(getCurrentColumnFamilyStore().indexManager.listIndexGroups());
    }

    private void writeRows(int rows)
    {
        for (int key = 0; key < rows; key++)
            execute("INSERT INTO %s (k, v) VALUES (?, ?)", key, key);
    }

    private static Set<String> directories(Collection<SSTableReader> sstables)
    {
        Set<String> directories = new HashSet<>();
        for (SSTableReader sstable : sstables)
            directories.add(sstable.descriptor.directory.parent().parent().toString());
        return directories;
    }
}
