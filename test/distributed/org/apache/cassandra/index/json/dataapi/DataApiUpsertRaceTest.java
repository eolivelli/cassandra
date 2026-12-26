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

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.exceptions.CASWriteUnknownException;

import org.apache.cassandra.distributed.Cluster;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Upserts by a filter without the key: a find, then the insertion of a document when the find found none.
 */
public class DataApiUpsertRaceTest extends DataApiClusterTester
{
    private static final Logger logger = LoggerFactory.getLogger(DataApiUpsertRaceTest.class);
    private static final int ROUNDS = 100;

    /**
     * Nothing makes the find and the insertion of one client atomic: two clients that both find nothing insert two
     * documents, and a find after them returns both. A client whose find starts after the insertion of the other was
     * acknowledged finds that document. With the same key in both, the conditional write lets only one win.
     */
    @Test
    public void testUpsertsOfTwoClients() throws Throwable
    {
        try (Cluster cluster = startCluster(config -> {}))
        {
            List<Client> clients = connect(cluster);
            ExecutorService executor = Executors.newFixedThreadPool(2);
            try
            {
                createCollection(clients);
                CyclicBarrier barrier = new CyclicBarrier(2);
                Counts unknown = new Counts();
                int duplicates = 0;
                for (int round = 0; round < ROUNDS; round++)
                {
                    String members = "'race': " + round;
                    Client a = clients.get(round % NODES);
                    Client b = clients.get((round + 1) % NODES);
                    Client c = clients.get((round + 2) % NODES);
                    Future<String> first = executor.submit(() -> upsert(barrier, a, members, "a"));
                    Future<String> second = executor.submit(() -> upsert(barrier, b, members, "b"));
                    Set<String> applied = new HashSet<>(List.of(first.get(), second.get()));
                    applied.remove("");
                    assertThat(applied).isNotEmpty();
                    assertThat(c.find(fresh('{' + members + '}'))).containsExactlyInAnyOrderElementsOf(applied);
                    duplicates += applied.size() - 1;

                    // the second starts after the insertion of the first was acknowledged
                    String next = "'sequence': " + round;
                    assertThat(upsert(null, a, next, "a")).isNotEmpty();
                    assertThat(upsert(null, b, next, "b")).isEmpty();

                    // the same key
                    String key = "same" + round;
                    Future<Boolean> one = executor.submit(() -> insert(barrier, a, key, unknown));
                    Future<Boolean> other = executor.submit(() -> insert(barrier, b, key, unknown));
                    assertThat(List.of(one.get(), other.get())).containsExactlyInAnyOrder(true, false);
                    assertThat(c.find(fresh("{'same': true}"))).hasSize(round + 1).contains(key);
                }
                logger.info("{} of {} races inserted two documents; results of proposals: {}", duplicates, ROUNDS,
                            unknown);
                assertNoErrorLogged(cluster);
            }
            finally
            {
                executor.shutdownNow();
                close(clients);
            }
        }
    }

    /** @return the id of the document inserted, empty when the find found one */
    private static String upsert(CyclicBarrier barrier, Client client, String members, String suffix) throws Exception
    {
        if (barrier != null)
            barrier.await();
        if (!client.find(fresh('{' + members + '}')).isEmpty())
            return "";
        String id = members + suffix;
        assertThat(client.insert(id.replace('\'', ' '), members)).isTrue();
        return id.replace('\'', ' ');
    }

    /**
     * Two proposals of the same key at once can leave a client without the result of its own, whatever the index: it
     * inserts again, and learns from the document that is there who won.
     */
    private static boolean insert(CyclicBarrier barrier, Client client, String id, Counts unknown) throws Exception
    {
        barrier.await();
        String document = document(id, "'same': true, 'by': " + client.node);
        while (true)
        {
            try
            {
                ResultSet result = client.execute(INSERT, client.key(id), document);
                return result.wasApplied() || document.equals(result.one().getString("doc_json"));
            }
            catch (CASWriteUnknownException e)
            {
                unknown.add("unknown");
            }
        }
    }
}
