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

package org.apache.cassandra.test.microbench.index.json;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import com.google.common.util.concurrent.Uninterruptibles;

import com.datastax.driver.core.BoundStatement;
import com.datastax.driver.core.Cluster;
import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.exceptions.BusyPoolException;
import com.datastax.driver.core.exceptions.DriverException;
import com.datastax.driver.core.exceptions.NoHostAvailableException;
import com.datastax.driver.core.exceptions.OperationTimedOutException;
import com.datastax.driver.core.exceptions.OverloadedException;
import com.datastax.driver.core.exceptions.QueryConsistencyException;
import com.datastax.driver.core.exceptions.UnavailableException;

import org.apache.cassandra.dht.Murmur3Partitioner;

/**
 * The tables of the benchmarks and their rows: {@code kv (id, doc)}, and {@code sai}, the same with {@code n} and
 * {@code s}, each with a SAI index. The row with a given number is always the same.
 */
class BenchmarkTable
{
    static final String KEYSPACE = "benchmark";
    static final long SEED = 740;
    static final int LIMIT = 100;

    /** One row in this many has a given {@code n}. */
    static final int DISTINCT_N = 10_000;
    private static final int DISTINCT_S = 1_000;

    /** The documents are made before a load, so that the client has little to do in it. The rows repeat them. */
    private static final int DOCUMENTS = 1 << 16;

    private static final int LOAD_ATTEMPTS = 10;
    private static final long LOAD_PAUSE_MILLIS = 200;

    final String name;
    final ReferenceDocument document;
    private final boolean indexed;
    private ByteBuffer[] documents;

    BenchmarkTable(String name, ReferenceDocument document)
    {
        if (!name.equals("kv") && !name.equals("sai"))
            throw new IllegalArgumentException("No table " + name);
        this.name = name;
        this.document = document;
        this.indexed = name.equals("sai");
    }

    void generateDocuments()
    {
        documents = IntStream.range(0, DOCUMENTS)
                             .parallel()
                             .mapToObj(i -> ByteBuffer.wrap(document.generate(SEED, i).getBytes(StandardCharsets.US_ASCII)))
                             .toArray(ByteBuffer[]::new);
    }

    /** @param memtable a memtable configuration, or null for the default one */
    void create(Cluster client, int replication, String memtable, Map<String, String> compaction)
    {
        try (Session session = client.connect())
        {
            session.execute("CREATE KEYSPACE " + KEYSPACE + " WITH replication = " +
                            "{ 'class' : 'NetworkTopologyStrategy', 'datacenter1' : " + replication + " }");
            StringBuilder create = new StringBuilder("CREATE TABLE ").append(KEYSPACE).append('.').append(name)
                                                                     .append(" (id text PRIMARY KEY, doc text")
                                                                     .append(indexed ? ", n int, s text)" : ")");
            String separator = " WITH ";
            if (memtable != null)
            {
                create.append(separator).append("memtable = '").append(memtable).append('\'');
                separator = " AND ";
            }
            if (!compaction.isEmpty())
            {
                create.append(separator).append("compaction = { 'class' : 'UnifiedCompactionStrategy'");
                compaction.forEach((option, value) -> create.append(", '").append(option).append("' : '").append(value).append('\''));
                create.append(" }");
            }
            session.execute(create.toString());
            if (indexed)
            {
                session.execute("CREATE CUSTOM INDEX ON " + KEYSPACE + ".sai (n) USING 'StorageAttachedIndex'");
                session.execute("CREATE CUSTOM INDEX ON " + KEYSPACE + ".sai (s) USING 'StorageAttachedIndex'");
            }
        }
    }

    PreparedStatement prepareInsert(Session session, ConsistencyLevel level)
    {
        String columns = indexed ? " (id, doc, n, s) VALUES (?, ?, ?, ?)" : " (id, doc) VALUES (?, ?)";
        return session.prepare("INSERT INTO " + KEYSPACE + '.' + name + columns).setConsistencyLevel(level);
    }

    BoundStatement bind(PreparedStatement insert, long row, long key)
    {
        BoundStatement statement = insert.bind().setString(0, "id-" + key).setBytesUnsafe(1, documents[(int) (row % DOCUMENTS)].duplicate());
        // From different digits, so that the two values are independent.
        if (indexed)
            statement.setInt(2, (int) (row % DISTINCT_N)).setString(3, "s-" + row / DISTINCT_N % DISTINCT_S);
        return statement;
    }

    /** Writes a row that must not be missing. The writes are not limited, so a replica can be late. */
    void insert(Session session, PreparedStatement insert, long row)
    {
        BoundStatement statement = bind(insert, row, row);
        for (int attempt = 1; ; attempt++)
        {
            try
            {
                session.execute(statement);
                return;
            }
            catch (DriverException e)
            {
                if (attempt == LOAD_ATTEMPTS || !isTransient(e))
                    throw e;
                Uninterruptibles.sleepUninterruptibly(attempt * LOAD_PAUSE_MILLIS, TimeUnit.MILLISECONDS);
            }
        }
    }

    private static boolean isTransient(DriverException e)
    {
        return e instanceof QueryConsistencyException || e instanceof UnavailableException || e instanceof OverloadedException ||
               e instanceof OperationTimedOutException || e instanceof BusyPoolException || e instanceof NoHostAvailableException;
    }

    /** The number of rows that {@code n = ? LIMIT 100} returns. */
    static int matchesOfN(long rows)
    {
        return (int) Math.min(LIMIT, rows / DISTINCT_N);
    }

    /** The highest tokens of a table with some rows, at most {@link #LIMIT}, in any order. */
    static long[] highestTokens(long rows)
    {
        PriorityQueue<Long> highest = new PriorityQueue<>();
        for (long row = 0; row < rows; row++)
        {
            ByteBuffer key = ByteBuffer.wrap(("id-" + row).getBytes(StandardCharsets.US_ASCII));
            long token = (Long) Murmur3Partitioner.instance.getToken(key).getTokenValue();
            if (highest.size() < LIMIT)
            {
                highest.add(token);
            }
            else if (token > highest.peek())
            {
                highest.poll();
                highest.add(token);
            }
        }
        return highest.stream().mapToLong(Long::longValue).toArray();
    }

    /** The number of rows that {@code token(id) > ? LIMIT 100} returns. */
    static int matchesAbove(long token, long[] highestTokens)
    {
        int matches = 0;
        for (long highest : highestTokens)
        {
            if (highest > token)
                matches++;
        }
        return matches;
    }
}
