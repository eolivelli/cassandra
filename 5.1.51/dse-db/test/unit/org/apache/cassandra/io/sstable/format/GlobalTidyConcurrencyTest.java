/*
 * Copyright DataStax, Inc.
 *
 * Please see the included license file for details.
 */

package org.apache.cassandra.io.sstable.format;

import java.io.File;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;
import java.util.stream.IntStream;

import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.utils.concurrent.Ref;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

@RunWith(BMUnitRunner.class)
public class GlobalTidyConcurrencyTest
{
    private static final Logger logger = LoggerFactory.getLogger(org.apache.cassandra.io.sstable.format.GlobalTidyConcurrencyTest.class);

    public static volatile boolean leakHappened = false;

    @BeforeClass
    public static void setup()
    {
        System.setProperty("cassandra.debugrefcount", "true");
        System.setProperty("org.jboss.byteman.verbose", "true");
    }

    /**
     * This is a basic concurrency test for {@link SSTableReader.GlobalTidy}
     *
     * The scenario is to emulate basic get -> work -> release workflow for the same
     * sstable in multiple threads.
     *
     * The test detects:
     * - assertion failures in GlobalTidy code
     * - resource leaks
     * - GlobalTidy.lookup modification when the relevant Ref is alive
     */
    @Test
    @BMRule(name = "Count leaks",
            targetClass="Ref$State",
            targetMethod="reportLeak",
            targetLocation="AT EXIT",
            action="org.apache.cassandra.io.sstable.format.GlobalTidyConcurrencyTest.leakHappened = true;")
    public void tidyVsGetRaceTest() throws InterruptedException
    {
        int NUM_THREADS = 32;
        Descriptor desc = createDescriptor();
        AtomicBoolean exit = new AtomicBoolean(false);
        CopyOnWriteArrayList<Object> errors = new CopyOnWriteArrayList<>();

        class TestThread extends Thread
        {
            public TestThread(int idx)
            {
                super("test-thread-" + idx);
            }

            @Override
            public void run()
            {
                try
                {
                    while (!exit.get())
                    {
                        Ref<SSTableReader.GlobalTidy> ref = SSTableReader.GlobalTidy.get(desc);
                        LockSupport.parkNanos(ThreadLocalRandom.current().nextInt(1000000));
                        Ref<SSTableReader.GlobalTidy> currentTidy = SSTableReader.GlobalTidy.lookup.get(desc);
                        assertTrue("no tidy for the descriptor?", currentTidy != null);
                        if (!currentTidy.refers(ref.get()))
                        {
                            String error = String.format("GlobalTidy to which we keep reference is different than the GlobalTidy associated with this descriptor in SSTableReader.GlobalTidy.lookup; local=%s, lookup=%s, descriptor=%s", ref.get(), currentTidy, desc);
                            ref.release();
                            throw new AssertionError(error);
                        }
                        ref.release();
                    }
                }
                catch (Throwable e)
                {
                    logger.error("Stopping test due to error ", e);
                    errors.add(e);
                    exit.set(true);
                }
            }
        }

        Thread[] threads = new Thread[NUM_THREADS];

        IntStream.range(0, NUM_THREADS)
                .forEach(idx -> threads[idx] = new TestThread(idx));

        for (Thread thread : threads)
        {
            thread.start();
        }

        int NUM_TICKS = 10;
        for (int tick = 0; tick < NUM_TICKS && !exit.get(); tick++)
        {
            Uninterruptibles.sleepUninterruptibly(1, TimeUnit.SECONDS);
            logger.info("Tick {}...", tick);
        }
        exit.set(true);

        for (Thread thread : threads)
        {
            thread.join();
        }

        if (!errors.isEmpty())
        {
            logger.error("Unexpected errors in the test:");
            errors.forEach(error -> logger.error("Error: ", error));
            assertTrue(errors.isEmpty());
        }

        assertFalse("check the logs, LEAK happened", leakHappened);
    }

    private Descriptor createDescriptor()
    {
        return new Descriptor(BigFormat.latestVersion.version,
                new File("whatever"),
                "keyspace",
                "table",
                1234,
                SSTableFormat.Type.BIG);
    }
}
