/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.perfparity.engine;

import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;

import com.datastax.driver.core.Cluster;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.SocketOptions;
import com.datastax.driver.core.policies.FallthroughRetryPolicy;
import org.apache.cassandra.perfparity.workload.Workload;

/**
 * CQL client over the same shaded DataStax java driver 3.x that {@code tools/stress} uses
 * ({@code cassandra-driver-core-*-shaded.jar}, already on the tool classpath).
 *
 * <p>Point reads are prepared; writes and searches are unprepared statement strings, mirroring
 * OpenSearch's per-request JSON bodies (both engines parse the request text on every write/search).
 *
 * <p>Timeout/retry budgets match {@link OpenSearchClient}: a 60 s driver read timeout (instead of the
 * driver default 12 s) equals the HTTP client's 60 s request timeout, and {@link FallthroughRetryPolicy}
 * disables the driver's default transparent retries (the HTTP client never retries) — a stalled request
 * becomes an error sample at the same threshold on both engines instead of an error on one and a
 * silently retried success on the other.
 */
public final class CassandraClient implements EngineClient
{
    /** same budget as OpenSearchClient's per-request HTTP timeout */
    static final int READ_TIMEOUT_MILLIS = 60_000;

    private final Cluster cluster;
    private final Session session;
    private final Workload workload;
    private volatile PreparedStatement read;

    public CassandraClient(String host, int port, Workload workload)
    {
        this.workload = workload;
        this.cluster = Cluster.builder()
                              .addContactPoint(host)
                              .withPort(port)
                              .withSocketOptions(new SocketOptions().setReadTimeoutMillis(READ_TIMEOUT_MILLIS))
                              .withRetryPolicy(FallthroughRetryPolicy.INSTANCE)
                              .withoutJMXReporting()
                              .build();
        this.session = cluster.connect();
    }

    @Override
    public String engineName()
    {
        return "cassandra";
    }

    @Override
    public void setupSchema() throws Exception
    {
        session.execute("CREATE KEYSPACE IF NOT EXISTS " + Workload.KEYSPACE +
                        " WITH replication = { 'class': 'SimpleStrategy', 'replication_factor': 1 }");
        for (String ddl : workload.cassandraSchema())
            session.execute(ddl);
        read = session.prepare("SELECT id FROM " + workload.qualifiedTable() + " WHERE id = ?");
        awaitSearchable();
    }

    /** Newly created SAI indexes may briefly report as unavailable; retry every search shape until they serve. */
    private void awaitSearchable() throws Exception
    {
        SplittableRandom rnd = new SplittableRandom(0);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        for (int i = 0; i < workload.searchCount(); i++)
        {
            while (true)
            {
                try
                {
                    search(i, rnd);
                    break;
                }
                catch (Exception e)
                {
                    if (System.nanoTime() > deadline)
                        throw e;
                    Thread.sleep(200);
                }
            }
        }
    }

    @Override
    public void truncate()
    {
        session.execute("TRUNCATE " + workload.qualifiedTable());
    }

    @Override
    public void write(long id)
    {
        session.execute(workload.cassandraInsert(id));
    }

    @Override
    public boolean readById(long id)
    {
        return session.execute(read.bind(id)).one() != null;
    }

    @Override
    public void search(int queryIndex, SplittableRandom rnd)
    {
        ResultSet rs = session.execute(workload.cassandraSearch(queryIndex, rnd));
        for (Row ignored : rs)
        {
            // consume: search latency includes materializing the (LIMIT-bounded) result set
        }
    }

    @Override
    public void finishLoad()
    {
        // Cassandra writes are immediately queryable (memtable index) — nothing to do.
    }

    /**
     * Cheap corpus sanity check before a mixed run: point-read a few sampled ids including the last one.
     * A full {@code COUNT(*)} can take minutes at 10M+ rows, and a load that completed rows {@code [0, N)}
     * necessarily wrote these samples — their absence means the corpus was never loaded (or loaded with a
     * smaller {@code --rows}).
     */
    @Override
    public void verifyCorpus(long expectedRows) throws Exception
    {
        for (long id : new long[]{ 0L, expectedRows / 2, expectedRows - 1 })
        {
            if (!readById(id))
                throw new IllegalStateException("row id " + id + " not found in " + workload.qualifiedTable() +
                                                " but --rows is " + expectedRows +
                                                " — load the corpus first (perf-parity load --engine cassandra --rows " +
                                                expectedRows + " ...) or pass the loaded row count");
        }
    }

    @Override
    public void close()
    {
        cluster.close();
    }
}
