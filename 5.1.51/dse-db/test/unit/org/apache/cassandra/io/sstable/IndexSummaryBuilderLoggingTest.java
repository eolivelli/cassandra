/*
 * Copyright DataStax, Inc.
 *
 * Please see the included license file for details.
 */

package org.apache.cassandra.io.sstable;

import java.io.File;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.stream.Collectors;

import org.junit.Test;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import org.apache.cassandra.db.BufferDecoratedKey;
import org.apache.cassandra.dht.ByteOrderedPartitioner;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.InMemoryLogAppender;

import static org.apache.cassandra.io.sstable.IndexSummaryBuilder.defaultExpectedKeySize;
import static org.hamcrest.CoreMatchers.hasItem;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.Assert.assertEquals;

/**
 * This test is a result of investigation done in DSP-23270.
 * It makes sure the details reported in the error and debug logs are correct.
 */
public class IndexSummaryBuilderLoggingTest
{
    private static final Descriptor SSTABLE_DESC = new Descriptor(new File("/tmp"), "test-ksname", "test-cfname", 1);

    private List<ILoggingEvent> logEvents = Collections.emptyList();

    @Test
    public void shouldLogSummaryWhenIndexSummaryIsBuilt() throws Exception
    {
        //given inserted keys are wider than default expected key size but there is enough memory to build summary
        int defaultKeySize = 64;
        int insertedKeySize = defaultKeySize * 2;
        int insertedIndexEntrySize = insertedKeySize + Long.BYTES;  //key + position
        int expectedKeysInSummary = 10;
        IndexSummaryBuilder.indexSummarySizeLimit = insertedIndexEntrySize * expectedKeysInSummary;
        int interval = 2;
        int keysInSSTable = expectedKeysInSummary * interval;
        IndexSummaryBuilder summaryBuilder = new IndexSummaryBuilder(keysInSSTable, interval, Downsampling.BASE_SAMPLING_LEVEL, SSTABLE_DESC);

        //when
        buildSummary(insertedKeySize, keysInSSTable, summaryBuilder);

        //then
        assertEquals(expectedKeysInSummary, summaryBuilder.getKeysAdded());
        String expectedDebugMsg = String.format("Finished building index summary for sstable %s table %s.%s, expected sstable keys %s min_index_interval %s added keys %s estimated entry size %s average entry size %s used memory %s",
                SSTABLE_DESC.baseFilename(),
                SSTABLE_DESC.ksname,
                SSTABLE_DESC.cfname,
                keysInSSTable,
                interval,
                expectedKeysInSummary,
                defaultExpectedKeySize,
                insertedIndexEntrySize,
                FileUtils.stringifyFileSize(insertedIndexEntrySize * expectedKeysInSummary));
        assertLogged(Level.DEBUG, expectedDebugMsg);
    }

    @Test
    public void shouldNotLogAnyErrorWhenMemoryWasNotExhausted() throws Exception
    {
        //given there is enough memory and keys are not wider than the expected default
        int defaultKeySize = 64;
        int indexEntrySize = defaultKeySize + Long.BYTES;  //key + position
        int expectedKeysInSummary = 10;
        IndexSummaryBuilder.indexSummarySizeLimit = indexEntrySize * expectedKeysInSummary;
        int interval = 1;
        IndexSummaryBuilder summaryBuilder = new IndexSummaryBuilder(expectedKeysInSummary, interval, Downsampling.BASE_SAMPLING_LEVEL, SSTABLE_DESC);

        //when
        buildSummary(defaultKeySize, expectedKeysInSummary, summaryBuilder);

        //then
        assertEquals(expectedKeysInSummary, summaryBuilder.getKeysAdded());
        assertNotLogged(Level.ERROR);
    }

    @Test
    public void shouldLogAnErrorWhenMemoryWasExhausted() throws Exception
    {
        //given there is not enough memory as the inserted keys are wider than expected default
        int defaultKeySize = 64;
        int insertedKeySize = defaultKeySize * 2;                        //double key + position
        int defaultIndexEntrySize = defaultKeySize + Long.BYTES;      //key + position
        int insertedIndexEntrySize = insertedKeySize + Long.BYTES;
        int expectedKeysInSummary = 10;

        int memoryLimit = defaultIndexEntrySize * expectedKeysInSummary;
        IndexSummaryBuilder.indexSummarySizeLimit = memoryLimit;
        int interval = 1024;

        int keysInSSTable = expectedKeysInSummary * interval;
        IndexSummaryBuilder summaryBuilder = new IndexSummaryBuilder(keysInSSTable, interval, Downsampling.BASE_SAMPLING_LEVEL, SSTABLE_DESC);

        //when
        buildSummary(insertedKeySize, keysInSSTable, summaryBuilder);

        //then
        assertEquals(expectedKeysInSummary / 2, summaryBuilder.getKeysAdded());

        int advisedInterval = interval * 2;
        int memoryUsed = insertedIndexEntrySize * 6;
        String expectedErrorMsg = String.format("The current memory capacity of index summary (%s) exceeded (%s), index summary will not cover full sstable %s. " +
                        "You should increase min_index_interval (%d) for table %s.%s, the advised value is %d based on your current estimated number of keys %d.",
                FileUtils.stringifyFileSize(memoryUsed),
                FileUtils.stringifyFileSize(memoryLimit),
                SSTABLE_DESC.baseFilename(),
                interval,
                SSTABLE_DESC.ksname,
                SSTABLE_DESC.cfname,
                advisedInterval,
                keysInSSTable);
        assertLogged(Level.ERROR, expectedErrorMsg);

        String expectedDebugMsg = String.format("The estimated key size configured via system property is %d, while the calculated average entry size is %d. " +
                        "The expected memory usage based on th estimated key size is %s, while the total memory needed to store %s keys is %s " +
                        "table %s.%s sstable %s",
                defaultExpectedKeySize,
                insertedIndexEntrySize,
                FileUtils.stringifyFileSize(expectedKeysInSummary * defaultIndexEntrySize),
                keysInSSTable,
                FileUtils.stringifyFileSize(expectedKeysInSummary * insertedIndexEntrySize),
                SSTABLE_DESC.ksname,
                SSTABLE_DESC.cfname,
                SSTABLE_DESC.baseFilename());
        assertLogged(Level.DEBUG, expectedDebugMsg);
    }

    private IndexSummary buildSummary(int keySize, int keys, IndexSummaryBuilder summary) throws Exception
    {
        return executeCollectingLogs(() -> {
            for (long i = 0; i < keys; i++)
            {
                BufferDecoratedKey key = createKey(keySize);
                summary.maybeAddEntry(key, i, 0, 0);
            }
            return summary.build(ByteOrderedPartitioner.instance);
        });
    }

    private <T> T executeCollectingLogs(Callable<? extends T> runnable) throws Exception
    {
        T result;
        try (InMemoryLogAppender appender = new InMemoryLogAppender(IndexSummaryBuilder.class))
        {
            result = runnable.call();
            this.logEvents = appender.events();
        }

        return result;
    }

    private void assertLogged(Level level, String msg)
    {
        List<String> logMessages = logEvents.stream()
                .filter(e -> e.getLevel() == level)
                .map(ILoggingEvent::getFormattedMessage)
                .collect(Collectors.toList());
        assertThat(logMessages, hasItem(msg));
    }

    private void assertNotLogged(Level level)
    {
        long msgCount = logEvents.stream()
                .filter(e -> e.getLevel() == level)
                .count();
        assertEquals(0, msgCount);
    }

    private BufferDecoratedKey createKey(int keySize)
    {
        ByteBuffer buffer = ByteBuffer.allocate(keySize);
        ByteOrderedPartitioner.BytesToken token = new ByteOrderedPartitioner.BytesToken(buffer);
        return new BufferDecoratedKey(token, buffer);
    }
}
