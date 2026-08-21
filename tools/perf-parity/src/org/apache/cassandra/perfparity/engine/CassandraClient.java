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

package org.apache.cassandra.perfparity.engine;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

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

    /**
     * Hard cap on waiting for initial index builds in {@link #setupSchema}: an ASYNC initial build over a large
     * pre-loaded corpus (e.g. a new sibling index added to a workload after the corpus was loaded) legitimately
     * takes minutes at 10M+ rows.
     */
    static final long INDEX_BUILD_WAIT_SECONDS = 1800;

    /** matches {@code CREATE CUSTOM INDEX [IF NOT EXISTS] <name> ON ...} (perf-parity workloads name every index) */
    private static final Pattern CREATE_INDEX =
        Pattern.compile("^\\s*CREATE\\s+CUSTOM\\s+INDEX\\s+(?:IF\\s+NOT\\s+EXISTS\\s+)?(\"[^\"]+\"|\\w+)\\s+ON\\s",
                        Pattern.CASE_INSENSITIVE);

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
        verifyIndexOptions();
        awaitIndexesBuilt();
        awaitSearchable();
    }

    /**
     * Single-node contract: {@code system."IndexInfo"} is node-local and this poll goes through the (load
     * balanced) session, so on a multi-node cluster it would reflect only each poll's coordinator. The rig is
     * single-node by design (the launcher configures one node, SimpleStrategy RF=1); if it ever grows nodes,
     * this must poll every host individually.
     * <p>
     * Blocks until every index the workload's DDL creates reports as BUILT. {@code CREATE CUSTOM INDEX IF NOT
     * EXISTS} over a table that already holds data (a corpus loaded before the index was added to the workload,
     * e.g. the FU-6b ngram sibling on a pre-FU6b corpus) triggers an ASYNC initial build, and until it completes
     * the index is not queryable — but the query shapes it accelerates transparently fall back to another index
     * on the column, so {@link #awaitSearchable} succeeds immediately and a run started too early would silently
     * measure the wrong path. {@code system."IndexInfo"} lists the BUILT indexes per keyspace (its
     * {@code table_name} column holds the keyspace name — see {@code SystemKeyspace.BuiltIndexes}).
     */
    /**
     * The workload DDL uses {@code CREATE CUSTOM INDEX IF NOT EXISTS}, so an index that already exists from a
     * previous run silently keeps its OLD options — e.g. a raised {@code max_term_size} on the ngram sibling
     * would be inert and could flip like-contains back to the automaton path without any signal. Fail fast
     * when a live index's options differ from the workload's DDL for that index.
     */
    private void verifyIndexOptions() throws Exception
    {
        java.util.Map<String, String> expected = indexOptionsByName(workload.cassandraSchema());
        if (expected.isEmpty())
            return;
        for (Row row : session.execute("SELECT index_name, options FROM system_schema.indexes WHERE keyspace_name = '"
                                       + Workload.KEYSPACE + "' ALLOW FILTERING"))
        {
            String name = row.getString("index_name");
            String ddl = expected.get(name);
            if (ddl == null)
                continue;
            java.util.Map<String, String> live = row.getMap("options", String.class, String.class);
            // compare only the options the DDL specifies (the server adds e.g. the class_name/target entries)
            for (java.util.Map.Entry<String, String> option : parseDdlOptions(ddl).entrySet())
            {
                String liveValue = live.get(option.getKey());
                if (!option.getValue().equals(liveValue))
                    throw new IllegalStateException("Index " + name + " already exists with option '" + option.getKey()
                                                    + "' = " + liveValue + " but the workload DDL wants " + option.getValue()
                                                    + ". Drop the index (or the keyspace) and rerun: CREATE INDEX IF NOT"
                                                    + " EXISTS does not update options.");
            }
        }
    }

    /** index name -> full DDL statement, for the workload's CREATE CUSTOM INDEX statements. */
    private static java.util.Map<String, String> indexOptionsByName(List<String> schema)
    {
        java.util.Map<String, String> byName = new java.util.HashMap<>();
        java.util.regex.Pattern p = java.util.regex.Pattern.compile(
            "CREATE\\s+CUSTOM\\s+INDEX\\s+(?:IF\\s+NOT\\s+EXISTS\\s+)?(\\S+)\\s+ON\\s.*WITH\\s+OPTIONS",
            java.util.regex.Pattern.CASE_INSENSITIVE | java.util.regex.Pattern.DOTALL);
        for (String ddl : schema)
        {
            java.util.regex.Matcher m = p.matcher(ddl);
            if (m.find())
                byName.put(m.group(1), ddl);
        }
        return byName;
    }

    /** The scalar option values of a CREATE CUSTOM INDEX DDL ('max_term_size': '1MiB' -> max_term_size=1MiB). */
    private static java.util.Map<String, String> parseDdlOptions(String ddl)
    {
        java.util.Map<String, String> options = new java.util.HashMap<>();
        java.util.regex.Matcher m = java.util.regex.Pattern.compile("'([a-z_0-9]+)'\\s*:\\s*'((?:[^'\\\\]|'')*)'").matcher(ddl);
        while (m.find())
        {
            String key = m.group(1);
            String value = m.group(2);
            // skip nested json (the analyzer definition contains quoted keys too); only compare simple scalars
            if (!value.contains("{") && !ddl.contains("\"" + key + "\""))
                options.put(key, value);
        }
        return options;
    }

    private void awaitIndexesBuilt() throws Exception
    {
        List<String> expected = indexNames(workload.cassandraSchema());
        if (expected.isEmpty())
            return;
        String query = "SELECT index_name FROM system.\"IndexInfo\" WHERE table_name = '" + Workload.KEYSPACE + '\'';
        long start = System.nanoTime();
        long deadline = start + TimeUnit.SECONDS.toNanos(INDEX_BUILD_WAIT_SECONDS);
        long nextProgress = start + TimeUnit.SECONDS.toNanos(10);
        while (true)
        {
            Set<String> built = new HashSet<>();
            for (Row row : session.execute(query))
                built.add(row.getString("index_name"));
            List<String> missing = new ArrayList<>();
            for (String name : expected)
                if (!built.contains(name))
                    missing.add(name);
            if (missing.isEmpty())
                return;
            long now = System.nanoTime();
            if (now > deadline)
                throw new IllegalStateException("indexes " + missing + " still not built after " +
                                                INDEX_BUILD_WAIT_SECONDS + "s — the initial index build is either " +
                                                "very large or stuck; check the server logs / nodetool compactionstats");
            if (now >= nextProgress)
            {
                System.out.println("perf-parity: waiting for initial index build (" +
                                   TimeUnit.NANOSECONDS.toSeconds(now - start) + "s elapsed): missing " + missing);
                nextProgress = now + TimeUnit.SECONDS.toNanos(10);
            }
            Thread.sleep(500);
        }
    }

    /**
     * The index names a workload's DDL creates: the {@code <name>} of every
     * {@code CREATE CUSTOM INDEX [IF NOT EXISTS] <name> ON ...} statement. Unquoted CQL identifiers are
     * server-side lowercase, so unquoted names are lowercased to match {@code system."IndexInfo"} content;
     * quoted names keep their exact spelling.
     */
    public static List<String> indexNames(List<String> ddlStatements)
    {
        List<String> names = new ArrayList<>();
        for (String ddl : ddlStatements)
        {
            Matcher m = CREATE_INDEX.matcher(ddl);
            if (!m.find())
                continue;
            String name = m.group(1);
            names.add(name.startsWith("\"") ? name.substring(1, name.length() - 1)
                                            : name.toLowerCase(Locale.ROOT));
        }
        return names;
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
