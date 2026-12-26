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
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.datastax.driver.core.Row;

import org.apache.cassandra.distributed.Cluster;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Pages of a find while another client writes to the rows that match.
 */
public class DataApiPagingUnderWritesTest extends DataApiClusterTester
{
    private static final Logger logger = LoggerFactory.getLogger(DataApiPagingUnderWritesTest.class);
    private static final int ROWS = 500;
    private static final int PAGE_SIZE = 20;
    private static final int SCANS = 16;
    private static final int LIMIT = 110;
    private static final String MATCHING = "{'tag': 1}";

    /**
     * A row of three does not change, one is updated and still matches, and one stops to match, or is deleted, and
     * comes back.
     */
    @Test
    public void testPagesWhileRowsChange() throws Throwable
    {
        try (Cluster cluster = startCluster(config -> {}))
        {
            List<Client> clients = connect(cluster);
            ExecutorService executor = Executors.newFixedThreadPool(2);
            AtomicBoolean stop = new AtomicBoolean();
            try
            {
                createCollection(clients);
                Set<String> steady = new HashSet<>();
                for (int i = 0; i < ROWS; i++)
                {
                    assertThat(clients.get(i % NODES).insert("d" + i, "'tag': 1, 'n': 0")).isTrue();
                    if (i % 3 != 2)
                        steady.add("d" + i);
                }
                assertThat(clients.get(0).find(fresh(MATCHING))).hasSize(ROWS).doesNotHaveDuplicates();

                Counts writes = new Counts();
                Future<?> writer = executor.submit(() -> write(clients, 1, stop, writes));
                Future<?> other = executor.submit(() -> write(clients, 2, stop, writes));
                Counts pages = new Counts();
                for (int scan = 0; scan < SCANS; scan++)
                {
                    List<Row> rows = scan(clients, FIND, scan, pages);
                    List<String> ids = ids(rows);
                    assertThat(ids).as("scan " + scan).doesNotHaveDuplicates().containsAll(steady);
                    for (Row row : rows)
                        assertThat(row.getString("doc_json")).contains("\"tag\": 1");
                    // fewer than the rows that always match
                    List<Row> limited = scan(clients, FIND + " LIMIT " + LIMIT, scan, pages);
                    assertThat(ids(limited)).as("limited scan " + scan).doesNotHaveDuplicates().hasSize(LIMIT);
                }
                stop.set(true);
                writer.get();
                other.get();
                logger.info("Pages {}, writes {}", pages, writes);
                assertNoErrorLogged(cluster);
            }
            finally
            {
                stop.set(true);
                executor.shutdown();
                close(clients);
            }
        }
    }

    /** One scan of two waits for the refresh, and two of four read each page through the next node. */
    private static List<Row> scan(List<Client> clients, String query, int scan, Counts pages)
    {
        String expression = scan % 2 == 0 ? fresh(MATCHING) : filter(MATCHING);
        List<Row> rows = new ArrayList<>();
        String state = null;
        int page = scan;
        do
        {
            int before = rows.size();
            state = clients.get(page % NODES).page(query, PAGE_SIZE, expression, state, rows);
            // only the last page may be short
            assertThat(rows.size() - before).isLessThanOrEqualTo(PAGE_SIZE);
            if (state != null && rows.size() - before < PAGE_SIZE)
                pages.add("short");
            pages.add("read");
            if (scan % 4 >= 2)
                page++;
        }
        while (state != null);
        return rows;
    }

    /** Writes to the rows whose number modulo 3 is {@code kind}. */
    private static void write(List<Client> clients, int kind, AtomicBoolean stop, Counts writes)
    {
        for (int n = 1; !stop.get(); n++)
        {
            for (int i = kind; i < ROWS && !stop.get(); i += 3)
            {
                Client client = clients.get((i + n) % NODES);
                String id = "d" + i;
                UUID version = client.version(id);
                if (kind == 1)
                {
                    assertThat(client.update(id, "'tag': 1, 'n': " + n, version)).isTrue();
                    writes.add("update");
                }
                else if (version == null)
                {
                    assertThat(client.insert(id, "'tag': 1, 'n': " + n)).isTrue();
                    writes.add("insert");
                }
                else if (i % 2 == 0)
                {
                    assertThat(client.delete(id, version)).isTrue();
                    writes.add("delete");
                }
                else
                {
                    assertThat(client.update(id, "'tag': " + (n % 2 + 1) + ", 'n': " + n, version)).isTrue();
                    writes.add("toggle");
                }
            }
        }
    }
}
