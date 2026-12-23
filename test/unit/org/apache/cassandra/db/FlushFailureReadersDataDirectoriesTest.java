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

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.dht.BootStrapper;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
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
 * Tests that a flush of a table with two data directories, one of whose writers fails to commit, releases the readers
 * of both and leaves no sstable.
 */
@RunWith(BMUnitRunner.class)
@BMRules(rules = { @BMRule(name = "the readers opened by a writer",
                           targetClass = "org.apache.cassandra.io.sstable.format.SSTableWriter$TransactionalProxy",
                           targetMethod = "openResult",
                           targetLocation = "AT EXIT",
                           condition = "$0.finalReader != null && " +
                                       "$0.finalReader.getKeyspaceName().equals(\"" + CQLTester.KEYSPACE + "\")",
                           action = "org.apache.cassandra.db.FlushFailureReadersDataDirectoriesTest" +
                                    ".opened($0.finalReader)"),
                   @BMRule(name = "the abort of a writer",
                           targetClass = "org.apache.cassandra.io.sstable.SSTableMultiWriter",
                           isInterface = true,
                           targetMethod = "abort",
                           targetLocation = "AT ENTRY",
                           condition = "callerEquals(\"flushMemtable\") && " +
                                       "$0.getFilename().contains(\"/" + CQLTester.KEYSPACE + "/\")",
                           action = "org.apache.cassandra.db.FlushFailureReadersDataDirectoriesTest.aborted()"),
                   @BMRule(name = "the commit of a writer",
                           targetClass = "org.apache.cassandra.io.sstable.SSTableMultiWriter",
                           isInterface = true,
                           targetMethod = "commit",
                           targetLocation = "AT ENTRY",
                           condition = "callerEquals(\"flushMemtable\") && " +
                                       "$0.getFilename().contains(\"/" + CQLTester.KEYSPACE + "/\") && " +
                                       "org.apache.cassandra.db.FlushFailureReadersDataDirectoriesTest.commitFails()",
                           action = "throw new RuntimeException(\"injected failure\")") })
public class FlushFailureReadersDataDirectoriesTest extends CQLTester
{
    private static final List<SSTableReader> opened = new CopyOnWriteArrayList<>();
    // the commit of the flush that fails, from 1, or 0 for none
    private static volatile int failingCommit;
    private static volatile int commits;
    private static volatile int aborted;

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization(() -> {
            Config config = DatabaseDescriptor.loadConfig();
            String first = config.data_file_directories[0];
            config.data_file_directories = new String[]{ first, first + "-second" };
            return config;
        });
        prePrepareServer();
        prepareServer();
        // the disks of a table are split by the tokens of the node
        TokenMetadata tokens = StorageService.instance.getTokenMetadata();
        tokens.clearUnsafe();
        tokens.updateNormalTokens(BootStrapper.getRandomTokens(tokens, 16), FBUtilities.getBroadcastAddressAndPort());
    }

    public static void opened(SSTableReader reader)
    {
        opened.add(reader);
    }

    public static void aborted()
    {
        aborted++;
    }

    public static boolean commitFails()
    {
        return ++commits == failingCommit;
    }

    @After
    public void clear()
    {
        failingCommit = 0;
        commits = 0;
        aborted = 0;
        opened.clear();
    }

    @Test
    public void failureOfTheSecondWriterReleasesTheReadersOfBoth()
    {
        failFlush(2);
        // the first writer committed and is not aborted, the second one is
        assertEquals(1, aborted);
    }

    @Test
    public void failureOfTheFirstWriterReleasesTheReadersOfBoth()
    {
        failFlush(1);
        // neither writer committed: both are aborted
        assertEquals(2, aborted);
    }

    private void failFlush(int failing)
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        disableCompaction();
        for (int i = 0; i < 1000; i++)
            execute("INSERT INTO %s (k, v) VALUES (?, ?)", i, i);

        failingCommit = failing;
        Throwable thrown = Assertions.catchThrowable(this::flush);
        failingCommit = 0;
        Assertions.assertThat(thrown).hasStackTraceContaining("injected failure");

        assertEquals(failing, commits);
        assertEquals(2, directories(opened).size());
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertTrue(cfs.getLiveSSTables().isEmpty());
        assertFalse(cfs.getTracker().getView().flushingMemtables.isEmpty());
        for (SSTableReader reader : opened)
            assertEquals(0, reader.selfRef().globalCount());
        for (File directory : cfs.getDirectories().getCFDirectories())
            Assertions.assertThat(directory.tryList(File::isFile)).isEmpty();
    }

    private static Set<String> directories(List<SSTableReader> sstables)
    {
        Set<String> directories = new HashSet<>();
        for (SSTableReader sstable : sstables)
            directories.add(sstable.descriptor.directory.parent().parent().toString());
        return directories;
    }
}
