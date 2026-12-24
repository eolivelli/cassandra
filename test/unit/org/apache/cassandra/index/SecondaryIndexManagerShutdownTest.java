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

package org.apache.cassandra.index;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;

/**
 * The shutdown of the index managers, in a class of its own since it stops their executors for the whole JVM.
 */
public class SecondaryIndexManagerShutdownTest
{
    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    /**
     * The shutdown runs each registered task once, also when another one fails, and not the tasks removed by their
     * handle; their time counts against its timeout.
     */
    @Test
    public void shutdownRunsTheRegisteredTasks() throws Exception
    {
        List<String> ran = new CopyOnWriteArrayList<>();
        SecondaryIndexManager.registerShutdownTask(() -> ran.add("first"));
        Runnable removed = SecondaryIndexManager.registerShutdownTask(() -> ran.add("removed"));
        SecondaryIndexManager.registerShutdownTask(() -> {
            throw new IllegalStateException("failing shutdown task");
        });
        SecondaryIndexManager.registerShutdownTask(() -> ran.add("second"));
        removed.run();

        SecondaryIndexManager.shutdownAndWait(1, TimeUnit.MINUTES);
        assertThat(ran).containsExactlyInAnyOrder("first", "second");
        assertEquals(0, SecondaryIndexManager.shutdownTaskCount());

        SecondaryIndexManager.shutdownAndWait(1, TimeUnit.MINUTES);
        assertEquals(2, ran.size());

        // the time of the tasks counts against the timeout, also when the executors have already stopped
        SecondaryIndexManager.registerShutdownTask(() -> {
            ran.add("late");
            long end = nanoTime() + TimeUnit.MILLISECONDS.toNanos(10);
            while (nanoTime() < end)
                Thread.onSpinWait();
        });
        assertThatThrownBy(() -> SecondaryIndexManager.shutdownAndWait(1, TimeUnit.MILLISECONDS))
        .isInstanceOf(TimeoutException.class);
        assertEquals(3, ran.size());

        // the tasks run alone, before the wait for the operations of a node, have the same bound
        SecondaryIndexManager.registerShutdownTask(() -> ran.add("alone"));
        SecondaryIndexManager.runShutdownTasks(1, TimeUnit.MINUTES);
        assertEquals(4, ran.size());
        SecondaryIndexManager.registerShutdownTask(() -> {
            ran.add("slow");
            long end = nanoTime() + TimeUnit.MILLISECONDS.toNanos(10);
            while (nanoTime() < end)
                Thread.onSpinWait();
        });
        assertThatThrownBy(() -> SecondaryIndexManager.runShutdownTasks(1, TimeUnit.MILLISECONDS))
        .isInstanceOf(TimeoutException.class);
        assertEquals(5, ran.size());
        assertEquals(0, SecondaryIndexManager.shutdownTaskCount());
    }
}
