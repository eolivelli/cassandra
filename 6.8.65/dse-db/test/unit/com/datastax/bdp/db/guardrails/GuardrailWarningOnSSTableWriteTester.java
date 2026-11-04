/*
 * Copyright DataStax, Inc.
 *
 * Please see the included license file for details.
 */

package com.datastax.bdp.db.guardrails;

import java.util.Arrays;
import java.util.Collection;

import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.Util;
import org.apache.cassandra.io.sstable.format.SSTableFormat;

/**
 * Tester for guardrails that produce a warning on SSTable write (flush and compact).
 */
@RunWith(Parameterized.class)
public abstract class GuardrailWarningOnSSTableWriteTester extends GuardrailTester
{
    private final SSTableFormat.Type sstableFormat;

    /**
     * @param sstableFormat the tested SSTable format, parameterized
     */
    GuardrailWarningOnSSTableWriteTester(SSTableFormat.Type sstableFormat)
    {
        this.sstableFormat = sstableFormat == SSTableFormat.Type.current() ? null : sstableFormat;
    }

    @Parameterized.Parameters(name = "SSTableFormat={0}")
    public static Collection<Object[]> generateData()
    {
        return Arrays.asList(new Object[][]{
                { SSTableFormat.Type.BIG },
                { SSTableFormat.Type.TRIE_INDEX },
        });
    }

    void assertNotWarnedOnFlush()
    {
        assertNotWarnedOnSSTableWrite(false, keyspace());
    }

    void assertNotWarnedOnCompact()
    {
        assertNotWarnedOnSSTableWrite(true, keyspace());
    }

    void assertNotWarnedOnSSTableWrite(boolean compact, String keyspace)
    {
        listener.clear();
        try
        {
            writeSSTables(keyspace, compact);
            listener.assertNotWarned();
            listener.assertNotFailed();
        }
        finally
        {
            listener.clear();
        }
    }

    void assertWarnedOnFlush(String ... expectedMessages)
    {
        assertWarnedOnSSTableWrite(false, expectedMessages);
    }

    void assertWarnedOnCompact(String ... expectedMessages)
    {
        assertWarnedOnSSTableWrite(true, expectedMessages);
    }

    void assertWarnedOnSSTableWrite(boolean compact, String... expectedMessages)
    {
        listener.clear();
        try
        {
            writeSSTables(keyspace(), compact);
            listener.assertContainsWarns(expectedMessages);
            listener.assertNotFailed();
        }
        finally
        {
            listener.clear();
        }
    }

    private void writeSSTables(String keyspace, boolean compact)
    {
        flush(keyspace);
        if (compact)
        {
            compact(keyspace);
        }
        if (sstableFormat != null)
        {
            listener.clear();
            Util.rewriteToFormat(getCurrentColumnFamilyStore(keyspace), sstableFormat);
        }
    }
}
