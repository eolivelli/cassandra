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

package org.apache.cassandra.index.json.fault;

import java.util.SortedMap;
import java.util.TreeMap;
import java.util.TreeSet;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.ParameterizedClass;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.filesystem.ListenableFileSystem.Unsubscribable;
import org.apache.cassandra.io.util.FileSystems;
import org.apache.cassandra.utils.Throwables;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The faults as a table without index sees them, and its comparison with what an index would hold. */
public class FaultyTableTest extends CQLTester
{
    private static final FileFaults faults = new FileFaults();
    private static WithProperties properties;
    private static Unsubscribable installed;

    @Rule
    public FaultRule faultRule = new FaultRule();

    @BeforeClass
    public static void setUpClass()
    {
        properties = FaultyFileSystem.properties();
        installed = FaultyFileSystem.create(FileSystems.jimfs(), faults).install();
        FileSystems.maybeCreateTmp();

        ServerTestUtils.daemonInitialization();
        DatabaseDescriptor.setCommitLogCompression(new ParameterizedClass("LZ4Compressor"));
        DatabaseDescriptor.setCommitLogWriteDiskAccessMode(Config.DiskAccessMode.standard);
        DatabaseDescriptor.setCommitFailurePolicy(Config.CommitFailurePolicy.ignore);
        CQLTester.setUpClass();
    }

    @AfterClass
    public static void restore()
    {
        // null when the set up failed
        if (installed != null)
            installed.close();
        properties.close();
    }

    @Test
    public void testFailedSyncOfTheCommitLogReachesTheCaller() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        try (Fault fault = faults.failSyncs(name -> name.contains("CommitLog")))
        {
            execute("INSERT INTO %s (k, v) VALUES (1, 'a')");
            assertThatThrownBy(() -> CommitLog.instance.sync(true)).isInstanceOf(FSWriteError.class)
                                                                   .hasRootCauseMessage("Input/output error");
            assertThat(fault.hits()).isGreaterThan(0);
        }
        CommitLog.instance.sync(true);
        assertRows(execute("SELECT * FROM %s"), row(1, "a"));
    }

    @Test
    public void testFailedSyncOfAFlushReachesTheCaller() throws Throwable
    {
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        execute("INSERT INTO %s (k, v) VALUES (1, 'a')");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        try (Fault fault = faults.failSyncs(name -> name.contains(table) && name.endsWith("Data.db")))
        {
            assertThatThrownBy(() -> cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS))
            .matches(t -> Throwables.isCausedBy(t, FSWriteError.class::isInstance))
            .hasRootCauseMessage("Input/output error");
            assertThat(fault.hits()).isEqualTo(1);
        }
        assertThat(cfs.getLiveSSTables()).isEmpty();
        assertRows(execute("SELECT * FROM %s"), row(1, "a"));
    }

    @Test
    public void testScanAndComparison() throws Throwable
    {
        createTable("CREATE TABLE %s (p text, c int, s int static, v text, w int, PRIMARY KEY (p, c))");
        execute("INSERT INTO %s (p, c, v, w) VALUES ('a', 1, 'x', 1)");
        execute("INSERT INTO %s (p, c, v) VALUES ('a', 2, 'x')");
        flush();
        execute("INSERT INTO %s (p, c, v, w) VALUES ('a', 3, 'x', 1)");
        execute("INSERT INTO %s (p, c, v, w) VALUES ('deleted', 1, 'x', 1)");
        execute("DELETE FROM %s WHERE p = 'deleted'");
        execute("INSERT INTO %s (p, s) VALUES ('static', 1)");

        SortedMap<String, String> rows = scan();
        assertThat(rows).containsOnlyKeys("p='a', c=1", "p='a', c=2", "p='a', c=3", "p='static', c=null");
        assertThat(rows.get("p='a', c=1")).isEqualTo(rows.get("p='a', c=3")).isNotEqualTo(rows.get("p='a', c=2"));
        SortedMap<String, String> onlyV = scan("v");
        assertThat(onlyV.get("p='a', c=1")).isEqualTo(onlyV.get("p='a', c=2"));
        assertThatThrownBy(() -> scan("unknown")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> scan("c")).isInstanceOf(IllegalArgumentException.class);

        RowSource table = new TableScan(keyspace(), currentTable());
        assertThat(RowComparison.assertSame(table, () -> new TreeMap<>(rows)).tableRows).isEqualTo(4);
        assertThatThrownBy(() -> RowComparison.assertSame(TreeMap::new, TreeMap::new)).isInstanceOf(AssertionError.class);
        assertThat(RowComparison.assertSameOrEmpty(TreeMap::new, TreeMap::new).tableRows).isEqualTo(0);

        SortedMap<String, String> index = new TreeMap<>(rows);
        index.remove("p='a', c=1");
        index.put("p='a', c=2", rows.get("p='a', c=1"));
        index.put("p='deleted', c=1", rows.get("p='a', c=1"));
        assertThatThrownBy(() -> RowComparison.assertSame(table, () -> index))
        .isInstanceOf(AssertionError.class)
        .hasMessage("The table has 4 rows, the index 4\n" +
                    "1 missing in the index:\n  p='a', c=1\n" +
                    "1 only in the index:\n  p='deleted', c=1\n" +
                    "1 with another content:\n  p='a', c=2");
    }

    @Test
    public void testScanWithVersions() throws Throwable
    {
        createTable("CREATE TABLE %s (p int, q text, c int, s int static, v text, m map<text, int>, PRIMARY KEY ((p, q), c))");
        execute("INSERT INTO %s (p, q, c, v) VALUES (1, 'a', 1, 'x') USING TIMESTAMP 10");
        execute("INSERT INTO %s (p, q, c, v) VALUES (1, 'a', 2, 'x') USING TIMESTAMP 10");
        execute("INSERT INTO %s (p, q, c, v) VALUES (1, 'a', 3, 'x') USING TIMESTAMP 11");
        execute("INSERT INTO %s (p, q, c, v) VALUES (1, 'a', 4, 'x') USING TIMESTAMP 10 AND TTL 100000");
        execute("INSERT INTO %s (p, q, s) VALUES (2, 'a', 1) USING TIMESTAMP 10");

        SortedMap<String, String> values = scan();
        assertThat(new TreeSet<>(values.values())).hasSize(2);
        TableScan scan = new TableScan(keyspace(), currentTable()).withVersions();
        SortedMap<String, String> versions = scan.scan();
        assertThat(versions).containsOnlyKeys(values.keySet());
        assertThat(versions.get("p=1, q='a', c=1")).isEqualTo(versions.get("p=1, q='a', c=2"));
        assertThat(new TreeSet<>(versions.values())).hasSize(4);

        execute("UPDATE %s USING TIMESTAMP 20 SET s = 1 WHERE p = 2 AND q = 'a'");
        execute("UPDATE %s USING TIMESTAMP 20 SET m['k'] = 1 WHERE p = 1 AND q = 'a' AND c = 1");
        SortedMap<String, String> before = scan.scan();
        execute("UPDATE %s USING TIMESTAMP 21 SET m['k'] = 1 WHERE p = 1 AND q = 'a' AND c = 1");
        RowComparison comparison = RowComparison.compare(before, scan.scan());
        assertThat(comparison.different).containsExactly("p=1, q='a', c=1");
        assertThat(RowComparison.compare(versions, before).different).containsExactly("p=1, q='a', c=1", "p=2, q='a', c=null");
    }

    private SortedMap<String, String> scan(String... columns)
    {
        return new TableScan(keyspace(), currentTable(), columns).scan();
    }
}
