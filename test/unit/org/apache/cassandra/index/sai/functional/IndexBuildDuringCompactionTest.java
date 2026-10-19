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

package org.apache.cassandra.index.sai.functional;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.IThrowableProxy;
import ch.qos.logback.classic.spi.ThrowableProxy;
import ch.qos.logback.core.AppenderBase;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.disk.v1.SSTableIndexWriter;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.SSTableRewriter;
import org.apache.cassandra.io.sstable.format.SSTableReader;

import static org.apache.cassandra.inject.Expression.expr;
import static org.apache.cassandra.inject.Expression.THIS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Reproducer for https://github.com/eolivelli/cassandra/issues/58: the initial SAI index build fails with
 * {@code IllegalArgumentException: new position should not be negative} when the index is created while a major
 * compaction of the table is running and has already opened its output early.
 * <p>
 * The major compaction is paused right after its first early open, when the live sstable set holds the early-opened
 * output and the compaction sources in their {@link SSTableReader.OpenReason#MOVED_START} form. The index is created
 * at that point, so its initial build runs over those readers.
 * <p>
 * Once the compaction completes, the index must be queryable, must cover every live sstable (the compaction output,
 * written by a compaction that started before the index existed) and must return all the matching rows.
 */
public class IndexBuildDuringCompactionTest extends SAITester
{
    private static final int SSTABLES = 4;
    private static final int ROWS_PER_SSTABLE = 1000;
    private static final int PAYLOAD_SIZE = 1024;

    private int preemptiveOpenIntervalInMiB;

    @Before
    public void setPreemptiveOpenInterval()
    {
        preemptiveOpenIntervalInMiB = DatabaseDescriptor.getSSTablePreemptiveOpenIntervalInMiB();
        // the smallest interval, so that the compaction output (about 4 MiB) is opened early several times
        DatabaseDescriptor.setSSTablePreemptiveOpenIntervalInMiB(1);
    }

    @After
    public void restorePreemptiveOpenInterval()
    {
        DatabaseDescriptor.setSSTablePreemptiveOpenIntervalInMiB(preemptiveOpenIntervalInMiB);
    }

    @Test
    public void testInitialBuildDuringMajorCompactionWithEarlyOpen() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, tag int, payload text) WITH " +
                    "compaction = {'class': 'UnifiedCompactionStrategy', 'enabled': 'false'} AND " +
                    "compression = {'enabled': 'false'}");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();

        Random random = new Random(58);
        for (int s = 0; s < SSTABLES; s++)
        {
            for (int i = 0; i < ROWS_PER_SSTABLE; i++)
            {
                int pk = s * ROWS_PER_SSTABLE + i;
                execute("INSERT INTO %s (pk, tag, payload) VALUES (?, ?, ?)", pk, pk % 10, randomPayload(random));
            }
            flush();
        }
        assertThat(cfs.getLiveSSTables()).hasSize(SSTABLES);

        // Pause the compaction right after its first early open, i.e. once the tracker exposes the early-opened output
        // and the MOVED_START sources in the live set: currentlyOpenedEarlyAt becomes positive when the output is opened
        // early, and the transaction is checkpointed before maybeReopenEarly returns.
        Injections.Barrier.BarrierBuilder pauseBuilder =
            Injections.newBarrier("pause_compaction_after_early_open", 2, false)
                      .add(InvokePointBuilder.newInvokePoint()
                                             .onClass(SSTableRewriter.class)
                                             .onMethod("maybeReopenEarly")
                                             .atExit());
        pauseBuilder.lastActionBuilder().conditions().when(expr(THIS).append(".currentlyOpenedEarlyAt > 0L"));
        Injections.Barrier pauseAfterEarlyOpen = pauseBuilder.build();

        BuildFailureAppender appender = new BuildFailureAppender();
        ch.qos.logback.classic.Logger writerLogger = (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(SSTableIndexWriter.class);
        writerLogger.addAppender(appender);

        CompletableFuture<Void> compaction = null;
        try
        {
            Injections.inject(pauseAfterEarlyOpen);

            compaction = CompletableFuture.runAsync(this::compact);
            waitForAssert(() -> assertThat(pauseAfterEarlyOpen.getCount()).isEqualTo(1), 60, TimeUnit.SECONDS);

            List<SSTableReader.OpenReason> openReasons = cfs.getLiveSSTables()
                                                            .stream()
                                                            .map(sstable -> sstable.openReason)
                                                            .collect(Collectors.toList());
            assertThat(openReasons).as("live sstables while the compaction is paused")
                                   .contains(SSTableReader.OpenReason.EARLY, SSTableReader.OpenReason.MOVED_START);

            // the initial build runs over the live set, including the MOVED_START sources and the EARLY output
            String index = createIndexAsync("CREATE CUSTOM INDEX ON %s(tag) USING 'StorageAttachedIndex'");
            waitForAssert(() -> assertFalse(cfs.indexManager.isIndexBuilding(index)), 60, TimeUnit.SECONDS);

            // let the compaction complete
            pauseAfterEarlyOpen.countDown();
            compaction.get(60, TimeUnit.SECONDS);

            if (!isIndexQueryable(KEYSPACE, index))
                throw new AssertionError("Index " + index + " is not queryable after its initial build ran during a " +
                                         "major compaction with live sstables " + openReasons, appender.failure());

            // the index is queryable, so every live sstable (now the compaction output) must be indexed
            IndexContext indexContext = getIndexContext(index);
            for (SSTableReader sstable : cfs.getLiveSSTables())
                assertTrue("Live sstable " + sstable.descriptor + " is not indexed by the queryable index " + index,
                           indexContext.getView().containsSSTableIndex(sstable.descriptor));

            assertNumRows(SSTABLES * ROWS_PER_SSTABLE / 10, "SELECT pk FROM %%s WHERE tag = 3");
        }
        finally
        {
            pauseAfterEarlyOpen.disable();
            pauseAfterEarlyOpen.countDown();
            writerLogger.detachAppender(appender);
            if (compaction != null)
                compaction.get(60, TimeUnit.SECONDS);
        }
    }

    private static String randomPayload(Random random)
    {
        char[] chars = new char[PAYLOAD_SIZE];
        for (int i = 0; i < chars.length; i++)
            chars[i] = (char) ('a' + random.nextInt(26));
        return new String(chars);
    }

    /**
     * Captures the exception logged by {@link SSTableIndexWriter} when it aborts the index build of an sstable.
     */
    private static class BuildFailureAppender extends AppenderBase<ILoggingEvent>
    {
        private final List<Throwable> failures = new ArrayList<>();

        private BuildFailureAppender()
        {
            setContext((ch.qos.logback.classic.LoggerContext) LoggerFactory.getILoggerFactory());
            start();
        }

        @Override
        protected synchronized void append(ILoggingEvent event)
        {
            IThrowableProxy proxy = event.getThrowableProxy();
            if (event.getLevel().isGreaterOrEqual(Level.WARN) && proxy instanceof ThrowableProxy)
                failures.add(((ThrowableProxy) proxy).getThrowable());
        }

        private synchronized Throwable failure()
        {
            return failures.isEmpty() ? null : failures.get(0);
        }
    }
}
