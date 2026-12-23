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

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import com.google.common.base.Throwables;
import org.junit.After;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.assertj.core.api.Assertions;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.apache.cassandra.config.CassandraRelevantProperties.UCS_L0_SHARDS_ENABLED;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Tests that a flush that fails after its writers opened their readers, and before its sstables reach the tracker,
 * releases those readers and keeps its failure.
 */
@RunWith(BMUnitRunner.class)
@BMRules(rules = { @BMRule(name = "the readers opened by a writer",
                           targetClass = "org.apache.cassandra.io.sstable.format.SSTableWriter$TransactionalProxy",
                           targetMethod = "openResult",
                           targetLocation = "AT EXIT",
                           condition = "$0.finalReader != null && " +
                                       "$0.finalReader.getKeyspaceName().equals(\"" + CQLTester.KEYSPACE + "\")",
                           action = "org.apache.cassandra.db.FlushFailureReadersTest.opened($0.finalReader)"),
                   @BMRule(name = "the abort of a writer",
                           targetClass = "org.apache.cassandra.io.sstable.SSTableMultiWriter",
                           isInterface = true,
                           targetMethod = "abort",
                           targetLocation = "AT ENTRY",
                           condition = "callerEquals(\"abortWriters\") && " +
                                       "$0.getFilename().contains(\"/" + CQLTester.KEYSPACE + "/\")",
                           action = "org.apache.cassandra.db.FlushFailureReadersTest.aborted()"),
                   @BMRule(name = "a writer whose abort fails",
                           targetClass = "org.apache.cassandra.io.sstable.SSTableMultiWriter",
                           isInterface = true,
                           targetMethod = "abort",
                           targetLocation = "AT ENTRY",
                           condition = "callerEquals(\"abortWriters\") && " +
                                       "$0.getFilename().contains(\"/" + CQLTester.KEYSPACE + "/\") && " +
                                       "org.apache.cassandra.db.FlushFailureReadersTest.abortFails",
                           action = "throw new RuntimeException(\"injected abort failure\")"),
                   @BMRule(name = "the readers of a writer are opened",
                           targetClass = "org.apache.cassandra.io.sstable.SSTableMultiWriter",
                           isInterface = true,
                           targetMethod = "openResult",
                           targetLocation = "AT EXIT",
                           condition = "callerEquals(\"flushMemtable\") && " +
                                       "$0.getFilename().contains(\"/" + CQLTester.KEYSPACE + "/\") && " +
                                       "org.apache.cassandra.db.FlushFailureReadersTest.failsAt(" +
                                       "org.apache.cassandra.db.FlushFailureReadersTest.OPENED)",
                           action = "throw new RuntimeException(\"injected failure\")"),
                   @BMRule(name = "the commit of a writer",
                           targetClass = "org.apache.cassandra.io.sstable.SSTableMultiWriter",
                           isInterface = true,
                           targetMethod = "commit",
                           targetLocation = "AT ENTRY",
                           condition = "callerEquals(\"flushMemtable\") && " +
                                       "$0.getFilename().contains(\"/" + CQLTester.KEYSPACE + "/\") && " +
                                       "org.apache.cassandra.db.FlushFailureReadersTest.failsAt(" +
                                       "org.apache.cassandra.db.FlushFailureReadersTest.WRITER_COMMIT)",
                           action = "throw new RuntimeException(\"injected failure\")"),
                   @BMRule(name = "the commit of the writer of the second shard",
                           targetClass = "org.apache.cassandra.io.sstable.format.SSTableWriter",
                           targetMethod = "commit",
                           targetLocation = "AT ENTRY",
                           condition = "callerEquals(\"ShardedMultiWriter.commit\", true) && " +
                                       "$0.getFilename().contains(\"/" + CQLTester.KEYSPACE + "/\") && " +
                                       "org.apache.cassandra.db.FlushFailureReadersTest.secondShardFails()",
                           action = "throw new RuntimeException(\"injected failure\")"),
                   @BMRule(name = "the abort of the writer of a shard",
                           targetClass = "org.apache.cassandra.io.sstable.format.SSTableWriter",
                           targetMethod = "abort",
                           targetLocation = "AT ENTRY",
                           condition = "callerEquals(\"ShardedMultiWriter.abort\", true) && " +
                                       "$0.getFilename().contains(\"/" + CQLTester.KEYSPACE + "/\")",
                           action = "org.apache.cassandra.db.FlushFailureReadersTest.shardAborted()"),
                   @BMRule(name = "the commit of the transaction",
                           targetClass = "org.apache.cassandra.db.lifecycle.LifecycleTransaction",
                           targetMethod = "doCommit",
                           targetLocation = "AT ENTRY",
                           condition = "$0.opType() == org.apache.cassandra.db.compaction.OperationType.FLUSH && " +
                                       "$0.tracker.metadata.keyspace.equals(\"" + CQLTester.KEYSPACE + "\") && " +
                                       "org.apache.cassandra.db.FlushFailureReadersTest.failsAt(" +
                                       "org.apache.cassandra.db.FlushFailureReadersTest.TRANSACTION_COMMIT)",
                           action = "throw new RuntimeException(\"injected failure\")"),
                   @BMRule(name = "the addition of the sstables to the tracker",
                           targetClass = "org.apache.cassandra.db.lifecycle.Tracker",
                           targetMethod = "replaceFlushed",
                           targetLocation = "AT ENTRY",
                           condition = "!$2.isEmpty() && " +
                                       "$0.metadata.keyspace.equals(\"" + CQLTester.KEYSPACE + "\") && " +
                                       "org.apache.cassandra.db.FlushFailureReadersTest.failsAt(" +
                                       "org.apache.cassandra.db.FlushFailureReadersTest.TRACKER)",
                           action = "throw new RuntimeException(\"injected failure\")"),
                   @BMRule(name = "after the sstables reached the tracker",
                           targetClass = "org.apache.cassandra.db.lifecycle.Tracker",
                           targetMethod = "dropOrUnloadSSTablesIfInvalid",
                           targetLocation = "AT ENTRY",
                           condition = "callerEquals(\"replaceFlushed\") && " +
                                       "$0.metadata.keyspace.equals(\"" + CQLTester.KEYSPACE + "\") && " +
                                       "org.apache.cassandra.db.FlushFailureReadersTest.failsAt(" +
                                       "org.apache.cassandra.db.FlushFailureReadersTest.AFTER_TRACKER)",
                           action = "throw new RuntimeException(\"injected failure\")") })
public class FlushFailureReadersTest extends CQLTester
{
    static final String OPENED = "the readers of a writer are opened";
    static final String WRITER_COMMIT = "the commit of a writer";
    static final String TRANSACTION_COMMIT = "the commit of the transaction";
    static final String TRACKER = "the addition of the sstables to the tracker";
    static final String SHARD_COMMIT = "the commit of the writer of the second shard";
    static final String AFTER_TRACKER = "after the sstables reached the tracker";

    // whether the abort of a writer by the flush throws instead of aborting it, as a failed deletion of its files would
    public static volatile boolean abortFails;

    private static final List<SSTableReader> opened = new CopyOnWriteArrayList<>();
    private static volatile String failure;
    private static volatile int aborted;
    private static volatile int shardCommits;
    private static volatile int shardsAborted;

    public static void opened(SSTableReader reader)
    {
        opened.add(reader);
    }

    public static void aborted()
    {
        aborted++;
    }

    public static void shardAborted()
    {
        shardsAborted++;
    }

    public static boolean secondShardFails()
    {
        return failsAt(SHARD_COMMIT) && ++shardCommits == 2;
    }

    public static boolean failsAt(String point)
    {
        return point.equals(failure);
    }

    @After
    public void clear()
    {
        failure = null;
        abortFails = false;
        aborted = 0;
        shardCommits = 0;
        shardsAborted = 0;
        opened.clear();
    }

    @Test
    public void flushKeepsTheReadersOfItsSSTables()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        writeRows();
        flush();
        assertFalse(opened.isEmpty());
        Assertions.assertThat(getCurrentColumnFamilyStore().getLiveSSTables())
                  .containsExactlyInAnyOrderElementsOf(opened);
        for (SSTableReader reader : opened)
            assertEquals(1, reader.selfRef().globalCount());
    }

    @Test
    public void failureOfTheCommitOfAWriterReleasesTheReaders()
    {
        assertSuppressed(testFailureReleasesTheReaders(WRITER_COMMIT));
        // the writer whose commit threw
        assertEquals(1, aborted);
        assertNoFileLeft();
    }

    @Test
    public void failureOfTheAbortOfAWriterKeepsTheFailureAndReleasesTheReaders()
    {
        abortFails = true;
        // the readers are released although the writer is not aborted, and the failure of the commit is kept
        assertSuppressed(testFailureReleasesTheReaders(WRITER_COMMIT), "injected abort failure");
    }

    @Test
    public void failureBeforeTheCommitsReleasesTheReaders()
    {
        assertSuppressed(testFailureReleasesTheReaders(OPENED));
        assertEquals(1, aborted);
        assertNoFileLeft();
    }

    @Test
    public void failureOfTheAbortOfAWriterBeforeTheCommitsKeepsTheFailureAndReleasesTheReaders()
    {
        abortFails = true;
        assertSuppressed(testFailureReleasesTheReaders(OPENED), "injected abort failure");
        // the transaction aborted although the abort of the writer threw
        assertNoTransactionLog();
    }

    @Test
    public void failureOfTheCommitOfTheTransactionReleasesTheReaders()
    {
        assertSuppressed(testFailureReleasesTheReaders(TRANSACTION_COMMIT));
        // a committed writer is never aborted
        assertEquals(0, aborted);
        assertNoFileLeft();
    }

    @Test
    public void failureBeforeTheSSTablesReachTheTrackerReleasesTheReaders()
    {
        assertSuppressed(testFailureReleasesTheReaders(TRACKER));
        assertEquals(0, aborted);
        // the transaction committed: the sstables stay on disk, for the next start to load them
        for (SSTableReader reader : opened)
            assertTrue(reader.getDataFile().exists());
        assertNoTransactionLog();
    }

    @Test
    public void failureAfterTheSSTablesReachedTheTrackerKeepsTheReaders()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        writeRows();
        failure = AFTER_TRACKER;
        Throwable thrown = Assertions.catchThrowable(this::flush);
        failure = null;
        Assertions.assertThat(thrown).hasStackTraceContaining("injected failure");

        // the tracker owns the readers of the live sstables
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertTrue(cfs.getTracker().getView().flushingMemtables.isEmpty());
        assertFalse(opened.isEmpty());
        Assertions.assertThat(cfs.getLiveSSTables()).containsExactlyInAnyOrderElementsOf(opened);
        for (SSTableReader reader : opened)
            assertEquals(1, reader.selfRef().globalCount());
        assertEquals(0, aborted);
        assertRows(execute("SELECT v FROM %s WHERE k = 7"), row(7));
    }

    @Test
    public void failureOfTheCommitOfTheWriterOfAShardReleasesTheReaders()
    {
        Throwable thrown;
        // a flush writes one sstable per shard
        try (WithProperties properties = new WithProperties().set(UCS_L0_SHARDS_ENABLED, true))
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = " +
                        "{'class': 'UnifiedCompactionStrategy', 'base_shard_count': '4', 'sstable_growth': '1', " +
                        "'min_sstable_size': '0B'}");
            thrown = failFlush(SHARD_COMMIT);
        }
        assertEquals(4, opened.size());
        // the writer of the shards aborts all of them, also the first one, which committed and only reports it
        assertEquals(1, aborted);
        assertEquals(4, shardsAborted);
        assertSuppressed(thrown, "Attempted to abort a committed operation");
        assertNoFileLeft();
    }

    private Throwable testFailureReleasesTheReaders(String point)
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        return failFlush(point);
    }

    /**
     * Checks that the injected failure is the root cause of the failure of the flush, with exactly the given suppressed
     * failures: a reader released twice would add one.
     */
    private static void assertSuppressed(Throwable thrown, String... messages)
    {
        Throwable injected = Throwables.getRootCause(thrown);
        assertEquals("injected failure", injected.getMessage());
        List<String> suppressed = new ArrayList<>();
        for (Throwable t : injected.getSuppressed())
            suppressed.add(t.getMessage());
        assertEquals(List.of(messages), suppressed);
    }

    /**
     * @return the failure of the flush, after checking that it released the readers
     */
    private Throwable failFlush(String point)
    {
        writeRows();
        failure = point;
        Throwable thrown = Assertions.catchThrowable(this::flush);
        failure = null;
        Assertions.assertThat(thrown).hasStackTraceContaining("injected failure");

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertTrue(cfs.getLiveSSTables().isEmpty());
        assertFalse(cfs.getTracker().getView().flushingMemtables.isEmpty());
        assertFalse(opened.isEmpty());
        for (SSTableReader reader : opened)
            assertEquals(0, reader.selfRef().globalCount());
        return thrown;
    }

    private void assertNoTransactionLog()
    {
        for (File directory : getCurrentColumnFamilyStore().getDirectories().getCFDirectories())
            Assertions.assertThat(directory.tryList((dir, name) -> name.endsWith(".log"))).isEmpty();
    }

    private void assertNoFileLeft()
    {
        for (File directory : getCurrentColumnFamilyStore().getDirectories().getCFDirectories())
            Assertions.assertThat(directory.tryList(File::isFile)).isEmpty();
    }

    private void writeRows()
    {
        disableCompaction();
        for (int i = 0; i < 1000; i++)
            execute("INSERT INTO %s (k, v) VALUES (?, ?)", i, i);
    }
}
