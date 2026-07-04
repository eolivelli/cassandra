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
import org.apache.cassandra.perfparity.workload.Workload;

/**
 * CQL client over the same shaded DataStax java driver 3.x that {@code tools/stress} uses
 * ({@code cassandra-driver-core-*-shaded.jar}, already on the tool classpath).
 *
 * <p>Point reads are prepared; writes and searches are unprepared statement strings, mirroring
 * OpenSearch's per-request JSON bodies (both engines parse the request text on every write/search).
 */
public final class CassandraClient implements EngineClient
{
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

    @Override
    public void close()
    {
        cluster.close();
    }
}
