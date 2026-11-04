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

package org.apache.cassandra.db.compaction;

import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.Util;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.schema.CreateTableStatement;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.SchemaManager;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.time.ApolloTime;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Test that sstables are correctly upgraded or filtered out.
 *
 * Inspired by DSP-22424.
 * <a href="https://docs.datastax.com/en/landing_page/doc/landing_page/compatibility.html">sstable formats</a>
 */
public class CompactionManagerUpgradeSSTablesTest
{
    private String ks;
    private static final String tbl = "tbl";
    private ColumnFamilyStore cfs;

    @BeforeClass
    public static void setupClass() throws Exception
    {
        SchemaLoader.prepareServer();
    }

    @Before
    public void setup() throws Exception
    {
        ks = "ks_" + ApolloTime.systemClockMillis();
        TableMetadata cfm = CreateTableStatement.parse(String.format("CREATE TABLE %s.%s (k INT PRIMARY KEY, v INT)", ks, tbl), ks).build();
        SchemaLoader.createKeyspace(ks, KeyspaceParams.simple(1), cfm);
        cfs = SchemaManager.instance.getColumnFamilyStoreInstanceForBaseCF(cfm.id);
    }

    @Test
    public void testUpgradeSStablesFromBigLatestToCurrent() throws ExecutionException, InterruptedException
    {
        testUpgradeSSTablesFromGivenVersion(SSTableFormat.Type.BIG.info.getLatestVersion());
    }

    @Test
    public void testUpgradeSStablesFromBigMCToCurrent() throws ExecutionException, InterruptedException
    {
        testUpgradeSSTablesFromGivenVersion(SSTableFormat.Type.BIG.info.getVersion("mc"));
    }

    @Test
    public void testUpgradeSStablesFromBigMDToCurrent() throws ExecutionException, InterruptedException
    {
        testUpgradeSSTablesFromGivenVersion(SSTableFormat.Type.BIG.info.getVersion("md"));
    }

    @Test
    public void testUpgradeSStablesFromTrieAAToCurrent() throws ExecutionException, InterruptedException
    {
        testUpgradeSSTablesFromGivenVersion(SSTableFormat.Type.TRIE_INDEX.info.getVersion("aa"));
    }

    @Test
    public void testUpgradeSStablesFromTrieACToCurrent() throws ExecutionException, InterruptedException
    {
        testUpgradeSSTablesFromGivenVersion(SSTableFormat.Type.TRIE_INDEX.info.getVersion("ac"));
    }

    @Test
    public void testUpgradeSStablesFromTrieADToCurrent() throws ExecutionException, InterruptedException
    {
        testUpgradeSSTablesFromGivenVersion(SSTableFormat.Type.TRIE_INDEX.info.getVersion("ad"));
    }

    @Test
    public void testUpgradeSStablesFromTrieBAToCurrent() throws ExecutionException, InterruptedException
    {
        testUpgradeSSTablesFromGivenVersion(SSTableFormat.Type.TRIE_INDEX.info.getVersion("ba"));
    }

    private void testUpgradeSSTablesFromGivenVersion(Version fromVersion) throws ExecutionException, InterruptedException
    {
        // given table with sstables in the BIG format
        makeSSTables();
        downgradeSSTables(fromVersion);
        assertEquals(3, cfs.getLiveSSTables().size());
        Set<Version> sstableVersionsBeforeUpgrade = liveSSTableVersions();
        assertEquals(1, sstableVersionsBeforeUpgrade.size());
        assertTrue(sstableVersionsBeforeUpgrade.stream().allMatch(v -> v.equals(fromVersion)));
        // when we upgrade sstables with excluding current version
        CompactionManager.AllSSTableOpStatus opStatus = CompactionManager.instance.performSSTableRewrite(cfs, true, 1);
        assertEquals(CompactionManager.AllSSTableOpStatus.SUCCESSFUL, opStatus);
        // then we get them upgraded to current version
        Set<Version> sstableVersionsAfterUpgrade = liveSSTableVersions();
        assertEquals(1, sstableVersionsBeforeUpgrade.size());
        assertTrue(sstableVersionsAfterUpgrade.stream().allMatch(v -> v.equals(SSTableFormat.latestVersion())));
    }

    private void makeSSTables()
    {
        for (int i = 0; i < 3; i++)
        {
            QueryProcessor.executeInternal(String.format("INSERT INTO %s.%s (k, v) VALUES(?, ?)", ks, tbl), i, i);
            cfs.forceBlockingFlush();
        }
        assertEquals(3, cfs.getLiveSSTables().size());
    }

    private void downgradeSSTables(Version toVersion)
    {
        Util.rewriteToFormat(cfs, toVersion, false, false, false);
    }

    private Set<Version> liveSSTableVersions()
    {
        return cfs.getLiveSSTables().stream().map(x -> x.descriptor.version).collect(Collectors.toSet());
    }
}
