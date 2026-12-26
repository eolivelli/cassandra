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

package org.apache.cassandra.index.json.dataapi;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.datastax.driver.core.Row;

import org.apache.cassandra.distributed.Cluster;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A find that waits for the refresh, right after a conditional write that another coordinator acknowledged.
 */
public class DataApiReadYourWritesTest extends DataApiClusterTester
{
    private static final Logger logger = LoggerFactory.getLogger(DataApiReadYourWritesTest.class);
    private static final int ROUNDS = 200;
    private static final int THREADS = 4;

    @Test
    public void testFindAfterEachWrite() throws Throwable
    {
        try (Cluster cluster = startCluster(config -> {}))
        {
            List<Client> clients = connect(cluster);
            ExecutorService executor = Executors.newFixedThreadPool(THREADS);
            try
            {
                createCollection(clients);
                long[] findMillis = new long[ROUNDS];
                Queue<String> misses = new ConcurrentLinkedQueue<>();
                List<Future<?>> threads = new ArrayList<>();
                for (int thread = 0; thread < THREADS; thread++)
                {
                    int first = thread;
                    threads.add(executor.submit(() -> {
                        for (int round = first; round < ROUNDS; round += THREADS)
                            findMillis[round] = round(clients, round, misses);
                    }));
                }
                for (Future<?> thread : threads)
                    thread.get();
                Arrays.sort(findMillis);
                logger.info("The find after an insert: median {} ms, 99% {} ms, max {} ms", findMillis[ROUNDS / 2],
                            findMillis[ROUNDS * 99 / 100], findMillis[ROUNDS - 1]);
                assertThat(misses).isEmpty();
                assertNoErrorLogged(cluster);
            }
            finally
            {
                executor.shutdownNow();
                close(clients);
            }
        }
    }

    /** @return the time of the find that follows the insertion */
    private static long round(List<Client> clients, int round, Queue<String> misses)
    {
        Client a = clients.get(round % NODES);
        Client b = clients.get((round + 1) % NODES);
        Client c = clients.get((round + 2) % NODES);
        String id = "d" + round;
        String before = "{'v': " + round + '}';
        String after = "{'v': {'$gte': " + (ROUNDS + round) + ", '$lt': " + (ROUNDS + round + 1) + "}}";

        assertThat(a.insert(id, "'v': " + round)).isTrue();
        long start = System.nanoTime();
        List<Row> inserted = b.execute(FIND, fresh(before)).all();
        long findMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        check(b, "insert", before, inserted, List.of(id), misses);
        UUID version = b.version(id);
        if (!inserted.isEmpty())
            assertThat(inserted.get(0).getUUID("tx_id")).isEqualTo(version);

        assertThat(b.update(id, "'v': " + (ROUNDS + round), version)).isTrue();
        check(c, "update, old value", before, c.execute(FIND, fresh(before)).all(), List.of(), misses);
        check(a, "update, new value", after, a.execute(FIND, fresh(after)).all(), List.of(id), misses);
        // by key no refresh is needed
        check(c, "update, by key", after, c.execute(FIND_BY_KEY, c.key(id), filter(after)).all(), List.of(id), misses);
        check(a, "update, by keys", after,
              a.execute(FIND_BY_KEYS, List.of(a.key(id), a.key("none")), filter(after)).all(), List.of(id), misses);

        assertThat(c.delete(id, c.version(id))).isTrue();
        check(a, "delete", after, a.execute(FIND, fresh(after)).all(), List.of(), misses);
        check(b, "delete, by key", after, b.execute(FIND_BY_KEY, b.key(id), filter(after)).all(), List.of(), misses);
        return findMillis;
    }

    private static void check(Client client,
                              String write,
                              String filter,
                              List<Row> rows,
                              List<String> expected,
                              Queue<String> misses)
    {
        if (!ids(rows).equals(expected))
            misses.add("after the " + write + ", " + filter + " through node " + client.node + ": " + rows +
                       ", and again: " + client.find(fresh(filter)));
    }
}
