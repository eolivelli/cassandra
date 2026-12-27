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

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import org.awaitility.Awaitility;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.exceptions.ReadFailureException;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Restarts of the three nodes, one after the other, each once the index of the one before is built: the clients of the
 * other nodes get right answers all the time.
 */
public class DataApiRollingRestartTest extends DataApiClusterTester
{
    private static final Logger logger = LoggerFactory.getLogger(DataApiRollingRestartTest.class);
    private static final int GROUPS = 100;
    private static final int GROUP_SIZE = 50;
    /** The finds to wait for before the first restart, and while the index of each node is held building. */
    private static final int FINDS_OF_A_PHASE = 50;

    private final List<Client> clients = new ArrayList<>();
    /** For each node, held to read by its requests and to write by its restart. */
    private final List<ReadWriteLock> locks = new ArrayList<>();
    private final Queue<String> failures = new ConcurrentLinkedQueue<>();
    /** The milliseconds of each find, by phase. */
    private final Map<String, Queue<Long>> finds = new ConcurrentHashMap<>();
    private volatile String phase = "all up";

    @FunctionalInterface
    private interface Restart
    {
        void run(Cluster cluster, int node) throws IOException;
    }

    @FunctionalInterface
    private interface Request<T>
    {
        T send(Client client);
    }

    /** The index of each node is built as soon as it is up, without a build. */
    @Test
    public void testRollingRestart() throws Throwable
    {
        testRollingRestart(this::restart);
    }

    /** The nodes lose the journals of their indexes, which are then built again from the whole table. */
    @Test
    public void testRollingRestartWithoutJournals() throws Throwable
    {
        testRollingRestart(this::restartWithoutJournal);
    }

    private void testRollingRestart(Restart restart) throws Throwable
    {
        try (Cluster cluster = startCluster(config -> {}))
        {
            ExecutorService executor = Executors.newFixedThreadPool(4);
            AtomicBoolean stop = new AtomicBoolean();
            try
            {
                clients.addAll(connect(cluster));
                for (int i = 0; i < NODES; i++)
                    locks.add(new ReentrantReadWriteLock());
                createCollection(clients);
                load(cluster, clients.get(0), GROUPS, GROUP_SIZE);
                List<Future<?>> workers = new ArrayList<>();
                for (int worker = 0; worker < 4; worker++)
                {
                    int number = worker;
                    workers.add(executor.submit(() -> {
                        for (int round = 0; !stop.get(); round++)
                        {
                            if (number % 2 == 0)
                                writeAndFind(number, round);
                            else
                                findGroup(number + round);
                        }
                    }));
                }
                awaitFinds();
                for (int node = 1; node <= NODES; node++)
                    restart.run(cluster, node);
                phase = "all up again";
                // reads that need every replica
                for (Client client : clients)
                {
                    for (int group = 0; group < 10; group++)
                        assertThat(client.findAt(ConsistencyLevel.ALL, fresh("{'group': " + group + '}')))
                        .hasSize(GROUP_SIZE);
                }
                stop.set(true);
                for (Future<?> worker : workers)
                    worker.get();
                assertThat(failures).isEmpty();
                assertNoErrorLogged(cluster);
            }
            finally
            {
                stop.set(true);
                executor.shutdown();
                logTimes();
                close(clients);
            }
        }
    }

    private void restart(Cluster cluster, int node)
    {
        IInvokableInstance instance = cluster.get(node);
        locks.get(node - 1).writeLock().lock();
        try
        {
            clients.get(node - 1).close();
            phase = "node " + node + " stops";
            long mark = instance.logs().mark();
            // a build would last longer than the start
            slowBuilds(instance);
            ClusterUtils.stopUnchecked(instance);
            awaitSeen(cluster, node, "Down");
            phase = "node " + node + " is down";
            // the last status that it told: it did not report a build as it stopped
            awaitBuilt(clients.get(node % NODES), instance);
            awaitFinds();
            phase = "node " + node + " starts";
            instance.startup();
            assertThat(indexStatus(instance)).isEqualTo("BUILD_SUCCEEDED");
            awaitSeen(cluster, node, "Up");
            clients.set(node - 1, new Client(cluster, node));
            assertThat(clients.get(node - 1).find(filter("{'group': 1}"))).hasSize(GROUP_SIZE);
            awaitBuilt(clients.get(node % NODES), instance);
            awaitBuilt(clients.get((node + 1) % NODES), instance);
            String builds = "is built again from|Building the JSON index of|Built the JSON index of";
            assertThat(instance.logs().grep(mark, builds).getResult()).isEmpty();
        }
        finally
        {
            locks.get(node - 1).writeLock().unlock();
        }
        phase = "node " + node + " is back";
        awaitFinds();
    }

    private void restartWithoutJournal(Cluster cluster, int node) throws IOException
    {
        IInvokableInstance instance = cluster.get(node);
        Client observer = clients.get(node % NODES);
        Client other = clients.get((node + 1) % NODES);
        locks.get(node - 1).writeLock().lock();
        try
        {
            clients.get(node - 1).close();
            phase = "node " + node + " stops";
            long stops = System.nanoTime();
            slowBuilds(instance);
            ClusterUtils.stopUnchecked(instance);
            awaitSeen(cluster, node, "Down");
            phase = "node " + node + " starts";
            long starts = System.nanoTime();
            startWithoutJournal(instance);
            awaitSeen(cluster, node, "Up");
            clients.set(node - 1, new Client(cluster, node));
            phase = "node " + node + " builds";
            long up = System.nanoTime();
            assertThat(clients.get(node - 1).find(filter("{'group': 1}"))).hasSize(GROUP_SIZE);
            awaitFinds();
            // it refused all that time, also the finds that it coordinates, which the others serve
            assertThat(indexStatus(instance)).isEqualTo("FULL_REBUILD_STARTED");
            endBuild(instance);
            long held = System.nanoTime();
            Awaitility.await().atMost(2, TimeUnit.MINUTES).pollInterval(50, TimeUnit.MILLISECONDS)
                      .until(() -> indexStatus(instance).equals("BUILD_SUCCEEDED"));
            long built = System.nanoTime();
            awaitBuilt(observer, instance);
            awaitBuilt(other, instance);
            logger.info("Node {}: stop {} ms, start {} ms, building held for {} ms and ended in {} ms, " +
                        "seen as built by the others {} ms later", node, millis(starts - stops), millis(up - starts),
                        millis(held - up), millis(built - held), millis(System.nanoTime() - built));
        }
        finally
        {
            locks.get(node - 1).writeLock().unlock();
        }
    }

    /** Waits for some finds of the workers in this phase. */
    private void awaitFinds()
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> {
                      Queue<Long> times = finds.get(phase);
                      return times != null && times.size() >= FINDS_OF_A_PHASE;
                  });
    }

    /** Inserts, updates and deletes a document, each through one node, and finds it through another. */
    private void writeAndFind(int worker, int round)
    {
        String id = "w" + worker + '_' + round;
        String before = "{'n': '" + id + "a'}";
        String after = "{'n': '" + id + "b'}";
        expect(round, "insert", true, client -> client.insert(id, "'n': '" + id + "a'"));
        expect(round + 1, "find after the insert", List.of(id), client -> timedFind(client, fresh(before)));
        expect(round + 1, "update", true, client -> client.update(id, "'n': '" + id + "b'", client.version(id)));
        expect(round + 2, "find of the old value", List.of(), client -> timedFind(client, fresh(before)));
        expect(round, "find of the new value", List.of(id), client -> timedFind(client, fresh(after)));
        expect(round + 2, "delete", true, client -> client.delete(id, client.version(id)));
        expect(round, "find after the delete", List.of(), client -> timedFind(client, fresh(after)));
    }

    private void findGroup(int round)
    {
        String filter = "{'group': " + round % GROUPS + '}';
        expect(round, "find of a group", (long) GROUP_SIZE, client -> {
            List<String> ids = timedFind(client, round % 2 == 0 ? filter(filter) : fresh(filter));
            return ids.stream().distinct().count() == ids.size() ? (long) ids.size() : -ids.size();
        });
    }

    private List<String> timedFind(Client client, String expression)
    {
        String during = phase;
        long start = System.nanoTime();
        List<String> ids = client.find(expression);
        finds.computeIfAbsent(during, p -> new ConcurrentLinkedQueue<>()).add(millis(System.nanoTime() - start));
        return ids;
    }

    /** Sends a request to a node that does not restart, the next ones after {@code first}, and records its failure. */
    private <T> void expect(int first, String what, T expected, Request<T> request)
    {
        for (int i = first; ; i++)
        {
            int node = i % NODES;
            if (!locks.get(node).readLock().tryLock())
                continue;
            String during = phase;
            try
            {
                T result = request.send(clients.get(node));
                if (!expected.equals(result))
                    failures.add(during + ": " + what + " through node " + (node + 1) + ": " + result);
            }
            catch (ReadFailureException e)
            {
                failures.add(during + ": " + what + " through node " + (node + 1) + ": " + e.getFailuresMap());
            }
            catch (RuntimeException e)
            {
                failures.add(during + ": " + what + " through node " + (node + 1) + ": " + e);
            }
            finally
            {
                locks.get(node).readLock().unlock();
            }
            return;
        }
    }

    private void logTimes()
    {
        finds.forEach((during, times) -> {
            long[] sorted = times.stream().mapToLong(Long::longValue).toArray();
            Arrays.sort(sorted);
            logger.info("Finds, {}: {}, median {} ms, 99% {} ms, max {} ms", during, sorted.length,
                        sorted[sorted.length / 2], sorted[sorted.length * 99 / 100], sorted[sorted.length - 1]);
        });
        logger.info("Failures: {}", failures);
    }

    private static long millis(long nanos)
    {
        return TimeUnit.NANOSECONDS.toMillis(nanos);
    }
}
