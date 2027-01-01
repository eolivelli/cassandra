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
package org.apache.cassandra.index.json.write;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.index.json.vector.VectorStore;
import org.apache.cassandra.index.json.vector.VectorTester;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Two shards that are written, refreshed and committed while threads insert and freeze, and others look at the views.
 */
public class LiveVectorsConcurrencyTest
{
    private static final int WRITES = Integer.getInteger("cassandra.test.json_index.live_vectors_writes", 2000);
    private static final int KEYS = 40;

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testEveryViewFollowsItsDocuments() throws Exception
    {
        ExecutorService threads = Executors.newCachedThreadPool();
        try (VectorTester.Steps steps = new VectorTester.Steps(1L << 30, 2, threads))
        {
            LiveVectorsTester tester = new LiveVectorsTester(folder.getRoot().toPath(),
                                                             new VectorStore.Limits(50, 1L << 30, 200),
                                                             (id, token) -> false, QueueFixture::factory, KEYS, steps);
            try
            {
                tester.open();
                Map<Integer, float[]> expected = new ConcurrentHashMap<>();
                AtomicInteger writing = new AtomicInteger(2);
                List<Future<?>> tasks = new ArrayList<>();
                for (int i = 0; i < 2; i++)
                {
                    QueueFixture.Shard shard = tester.fixture.shards.get(i);
                    Random random = new Random(i);
                    tasks.add(threads.submit(() -> {
                        try
                        {
                            write(tester, shard, random, expected);
                        }
                        finally
                        {
                            writing.decrementAndGet();
                        }
                        return null;
                    }));
                    tasks.add(threads.submit(whileWriting(writing, shard.queue::refresh)));
                }
                tasks.add(threads.submit(whileWriting(writing, () -> tester.store.sync())));
                tasks.add(threads.submit(whileWriting(writing, () -> {
                    try (LiveVectorsTester.LastView view = tester.view())
                    {
                        tester.assertRule(view.get(), 0);
                        tester.assertFound(view.get(), 0);
                        // still, after what the others did meanwhile
                        tester.assertRule(view.get(), 0);
                    }
                })));
                for (Future<?> task : tasks)
                    task.get(5, TimeUnit.MINUTES);

                tester.refresh();
                tester.assertLive(expected);
                assertThat(VectorTester.segments(tester.store)).isPositive();
                assertThat(steps.retries).isEmpty();
            }
            finally
            {
                tester.close();
            }
            assertThat(steps.space.used()).isZero();
        }
        finally
        {
            threads.shutdownNow();
            assertThat(threads.awaitTermination(1, TimeUnit.MINUTES)).isTrue();
        }
    }

    private interface Step
    {
        void run() throws IOException;
    }

    private static Callable<Void> whileWriting(AtomicInteger writing, Step step)
    {
        return () -> {
            while (writing.get() > 0)
                step.run();
            return null;
        };
    }

    private static void write(LiveVectorsTester tester, QueueFixture.Shard shard, Random random,
                              Map<Integer, float[]> expected) throws IOException
    {
        for (int i = 0; i < WRITES; i++)
        {
            int key;
            do
            {
                key = random.nextInt(KEYS);
            }
            while (tester.shardOf(key) != shard);
            float[] vector = random.nextInt(10) == 0 ? null : LiveVectorsTester.vector(random);
            QueueEntry entry = QueueEntry.of(QueueFixture.update(key, LiveVectorsTester.json(vector), i + 1),
                                             QueueFixture.COLUMN);
            assertThat(shard.queue.offer(entry, Lane.LIVE)).isTrue();
            // nothing is taken while the store is full
            while (shard.queue.pending() > 0)
            {
                LiveVectorsTester.drain(shard.queue);
                Thread.yield();
            }
            if (vector == null)
                expected.remove(key);
            else
                expected.put(key, vector);
        }
    }
}
