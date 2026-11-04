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
package org.apache.cassandra.io.sstable;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;

import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.Util;
import org.apache.cassandra.concurrent.TPCUtils;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.compaction.Verifier;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.SinglePartitionSliceCommandTest;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.dht.ByteOrderedPartitioner;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Type;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.sstable.format.trieindex.TrieIndexFormat;
import org.apache.cassandra.repair.RepairInfo;
import org.apache.cassandra.service.CacheService;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.streaming.SSTableStreamingSections;
import org.apache.cassandra.streaming.StreamException;
import org.apache.cassandra.streaming.StreamParameters;
import org.apache.cassandra.streaming.StreamPlan;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.hamcrest.Matchers.startsWith;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Tests backwards compatibility for SSTables
 */
public class LegacySSTableTest
{
    private static final Logger logger = LoggerFactory.getLogger(LegacySSTableTest.class);

    public static final String LEGACY_SSTABLE_PROP = "legacy-sstable-root";

    public static File LEGACY_SSTABLE_ROOT;

    private static final String LEGACY_TABLES_KEYSPACE = "legacy_tables";

    /**
     * When adding a new sstable version, add that one here.
     * See {@link #testGenerateSstables()} to generate sstables.
     * Take care on commit as you need to add the sstable files using {@code git add -f}
     *
     * There are two me sstables, where the sequence number indicates the C* version they come from.
     * For example:
     *     me-3025-big-* sstables are generated from 3.0.25
     *     me-31111-big-* sstables are generated from 3.11.11
     * Both exist because of differences introduced in 3.6 (and 3.11) in how frozen multi-cell headers are serialised
     *  without the sstable format `me` being bumped, ref CASSANDRA-15035
     *
     * Sequence numbers represent the C* version used when creating the SSTable, i.e. with #testGenerateSstables()
     */
    // "ca"/"cb" are converged-cassandra (CNDB) formats; they are not part of DSE upgrade/downgrade
    // compatibility paths (see upgradeDowngradeLegacyVersions below).
    //
    // legacy-sstables/cb has both a plain-numeric sstable (cb-1-*, used below as this version's actual
    // fixture) and a non-numeric (ULID) one added later by DSP-24600, sitting unused alongside it.
    // Parsing a non-numeric generation requires Descriptor.CNDB_SSTABLE_READ_ONLY_TOOL_PROPERTY to be
    // enabled (see its javadoc), which this test run does not do; that used to make AutomaticHeaderFix's
    // whole-data-directory scan (run for "m*" versions below, see SSTableHeaderFix#fixNonFrozenUDTIfUpgradeFrom30)
    // blow up whenever it stumbled onto that leftover cb ULID sstable file. Fixed by making
    // AutomaticHeaderFix skip (and warn about) sstables it can't parse instead of aborting outright,
    // see SSTableHeaderFix#parseDescriptor.
    //
    // "cc" (also a CNDB format, see DSP-25246/TrieIndexFormat#isCompatible) is deliberately NOT included
    // here, unlike "ca"/"cb": its legacy-sstables/cc fixture data uses only a non-numeric (ULID) sstable
    // generation, with no plain-numeric sstable alongside it the way legacy-sstables/cb has, so unlike
    // "cb" there's no numeric fixture this test could actually load and exercise as legacyVersion "cc"
    // without CNDB tool mode enabled. Note this property is now cached in a static final field at
    // Descriptor's class-init time (see isCndbSstableReadOnlyToolModeEnabled), so it can no longer be
    // reliably toggled at test-runtime via System.setProperty within a shared JVM like Gradle's unitTest
    // workers - exercising the enabled-property path would need a dedicated forked JVM with the property
    // set at launch, matching how BulkLoader actually sets it in production.
    public static final String[] legacyVersions = {"bb", "ba", "ad", "ac", "aa", /*"na", */ "me", "md", "mc", "mb", "ma", "cb", "ca"};
    public static final String[] upgradeDowngradeLegacyVersions = {"bb", "ba", "ad", "ac", "aa", /*"na", */ "me", "md", "mc", "mb", "ma"};

    // 1200 chars
    static final String longString = "0123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789" +
                                     "0123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789" +
                                     "0123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789" +
                                     "0123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789" +
                                     "0123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789" +
                                     "0123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789" +
                                     "0123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789" +
                                     "0123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789" +
                                     "0123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789" +
                                     "0123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789" +
                                     "0123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789" +
                                     "0123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789";

    @BeforeClass
    public static void startServer() throws ConfigurationException
    {
        // legacy sstables have been created with BOP
        DatabaseDescriptor.setPartitionerUnsafe(ByteOrderedPartitioner.instance);

        DatabaseDescriptor.daemonInitialization();

        DatabaseDescriptor.setIncrementalBackupsEnabled(false);

        String scp = System.getProperty(LEGACY_SSTABLE_PROP);
        Assert.assertNotNull("System property " + LEGACY_SSTABLE_PROP + " not set", scp);

        LEGACY_SSTABLE_ROOT = new File(scp).getAbsoluteFile();
        assertTrue("System property " + LEGACY_SSTABLE_ROOT + " does not specify a directory", LEGACY_SSTABLE_ROOT.isDirectory());

        SchemaLoader.prepareServer();
        StorageService.instance.initServer();
        Keyspace.setInitialized();
    }

    @Before
    public void defineSchema()
    {
        createKeyspace();
        for (String legacyVersion : legacyVersions)
        {
            createTables(legacyVersion);
        }
    }

    @After
    public void tearDown()
    {
        dropKeyspace();
    }

    /**
     * Get a descriptor for the legacy sstable at the given version.
     */
    protected Descriptor getDescriptor(String legacyVersion, String table) throws IOException
    {
        List<Path> files = Files.list(getTableDir(legacyVersion, table).toPath())
                                 .sorted()
                                 .collect(Collectors.toList());
        if (files.isEmpty())
            throw new RuntimeException(String.format("No files for verion=%s and table=%s", legacyVersion, table));

        // legacy-sstables/cb can contain more than one sstable "generation" for the same logical
        // fixture: a plain-numeric one (cb-1-*, from CNDB-6318) and a non-numeric (ULID) one added
        // later by DSP-24600 (see the comment on legacyVersions above). Files.list()'s iteration
        // order isn't guaranteed across filesystems, so just taking "the first file" isn't
        // reliable - it happened to return the numeric one locally, but CI's ordering returned
        // the ULID one first, which Descriptor.fromFilename can't parse here (needs
        // Descriptor#isCndbSstableReadOnlyToolModeEnabled, which this test doesn't enable).
        // Sort for determinism and skip any file we can't parse, rather than failing outright on
        // whichever file happens to come first; ignore intentionally empty directory .keep files.
        for (Path file : files)
        {
            if (".keep".equals(file.toFile().getName()))
                continue;
            try
            {
                return Descriptor.fromFilename(file.toFile());
            }
            catch (IllegalArgumentException e)
            {
                // try the next file
            }
        }

        return null;
    }

    private static Type getFormatType(String legacyVersion)
    {
        return legacyVersion.compareTo("m") <= 0 ? Type.TRIE_INDEX : Type.BIG;
    }

    private static boolean usesKeyCache(String legacyVersion)
    {
        return getFormatType(legacyVersion) == Type.BIG;
    }

    @Test
    public void testLoadLegacyCqlTables() throws Exception
    {
        DatabaseDescriptor.setColumnIndexCacheSize(99999);
        CacheService.instance.invalidateKeyCache();
        doTestLegacyCqlTables();
    }

    @Test
    public void testLoadLegacyCqlTablesShallow() throws Exception
    {
        DatabaseDescriptor.setColumnIndexCacheSize(0);
        CacheService.instance.invalidateKeyCache();
        doTestLegacyCqlTables();
    }

    @Test
    public void testUpgradeDowngradeUpgradeRoundTrip() throws Exception
    {
        for (String legacyVersion : upgradeDowngradeLegacyVersions)
        {
            // Verify everything when tables are first loaded
            logger.info("Loading legacy version: {}", legacyVersion);
            truncateLegacyTables(legacyVersion);
            loadLegacyTables(legacyVersion);
            createAndVerifyIndex(legacyVersion);
            int startCount = invalidateCache();
            verifyRangeReads(legacyVersion);
            verifyReads(legacyVersion);
            verifyCache(legacyVersion, startCount);

            // Upgrade and verify
            upgradeLegacyTables(legacyVersion, false);
            createAndVerifyIndex(legacyVersion);
            startCount = invalidateCache();
            verifyRangeReads(legacyVersion);
            verifyReads(legacyVersion);
            verifyCache(SSTableFormat.Type.current().info.getLatestVersion().getVersion(), startCount);

            // Downgrade to OSS and verify
            downgradeLegacyTables(legacyVersion, false);
            createAndVerifyIndex(legacyVersion);
            startCount = invalidateCache();
            verifyRangeReads(legacyVersion);
            verifyReads(legacyVersion);
            verifyCache(SSTableFormat.ossDowngradeVersion().getVersion(), startCount);

            // Upgrade again and verify
            upgradeLegacyTables(legacyVersion, false);
            createAndVerifyIndex(legacyVersion);
            startCount = invalidateCache();
            verifyRangeReads(legacyVersion);
            verifyReads(legacyVersion);
            verifyCache(SSTableFormat.Type.current().info.getLatestVersion().getVersion(), startCount);
            compactLegacyTables(legacyVersion);
        }
    }

    @Test
    public void testRegradeKeepGenerationSameDirectory() throws Exception
    {
        String legacyVersion = targetVersionFor(true).toString();

        truncateLegacyTables(legacyVersion);
        loadLegacyTables(legacyVersion);
        try
        {
            upgradeLegacyTables(legacyVersion, true);
            fail();
        }
        catch (IllegalArgumentException e)
        {
            // Re-grading an sstable with the same sstable versions _and_ keeping the sstable generation
            // would produce the same file names - so Regrader throws an exception in this case.
            assertThat(e.getMessage(), startsWith("Cannot keep generation for sstable"));
        }
    }

    @Test
    public void testUpgradeDowngradeUpgradeRoundTripKeepGeneration() throws Exception
    {
        for (String legacyVersion : upgradeDowngradeLegacyVersions)
        {
            // only the big format can keep generation
            if (legacyVersion.startsWith("m"))
            {
                // Verify everything when tables are first loaded
                logger.info("Loading legacy version: {}", legacyVersion);
                truncateLegacyTables(legacyVersion);
                List<ColumnFamilyStore> cfStores = loadLegacyTables(legacyVersion);
                int startCount = invalidateCache();
                verifyRangeReads(legacyVersion);
                verifyReads(legacyVersion);
                verifyCache(legacyVersion, startCount);

                List<Descriptor> initialDescriptors;
                List<Descriptor> testDescriptors;

                // Upgrade
                initialDescriptors = fetchDescriptors(cfStores);
                testDescriptors = upgradeLegacyTables(legacyVersion, true);
                verifySameGenerations(initialDescriptors, testDescriptors);
                startCount = invalidateCache();
                verifyRangeReads(legacyVersion);
                verifyReads(legacyVersion);
                verifyCache(SSTableFormat.Type.current().info.getLatestVersion().getVersion(), startCount);

                // Downgrade to OSS
                initialDescriptors = fetchDescriptors(cfStores);
                testDescriptors = downgradeLegacyTables(legacyVersion, true);
                verifySameGenerations(initialDescriptors, testDescriptors);
                startCount = invalidateCache();
                verifyRangeReads(legacyVersion);
                verifyReads(legacyVersion);
                verifyCache(SSTableFormat.ossDowngradeVersion().getVersion(), startCount);

                // Upgrade again
                initialDescriptors = fetchDescriptors(cfStores);
                testDescriptors = upgradeLegacyTables(legacyVersion, true);
                verifySameGenerations(initialDescriptors, testDescriptors);
                startCount = invalidateCache();
                verifyRangeReads(legacyVersion);
                verifyReads(legacyVersion);
                verifyCache(SSTableFormat.Type.current().info.getLatestVersion().getVersion(), startCount);
            }
        }
    }

    private static void verifySameGenerations(List<Descriptor> initialDescriptors, List<Descriptor> testDescriptors)
    {
        initialDescriptors.sort(Comparator.comparing(d -> d.generation));
        testDescriptors.sort(Comparator.comparing(d -> d.generation));

        String allDescs = initialDescriptors.stream()
                                            .map(Descriptor::toString)
                                            .collect(Collectors.joining(",\n    ", "\n    ", "\n"));
        String testDescs = testDescriptors.stream()
                                          .map(Descriptor::toString)
                                          .collect(Collectors.joining(",\n    ", "\n    ", "\n"));

        assertEquals("unexpected number of sstables:" + allDescs + " vs " + testDescs,
                     initialDescriptors.size(), testDescriptors.size());
        for (int i = 0; i < initialDescriptors.size(); i++)
        {
            Descriptor ref = initialDescriptors.get(i);
            Descriptor tst = testDescriptors.get(i);
            assertEquals("unexpected sstable generation number(s):" + allDescs + " vs " + testDescs, ref.generation, tst.generation);
        }
    }

    private static List<Descriptor> fetchDescriptors(List<ColumnFamilyStore> cfStores)
    {
        return cfStores.stream()
                       .flatMap(cfs -> cfs.getDirectories()
                                          .sstableLister(Directories.OnTxnErr.THROW)
                                          .skipTemporary(true) // avoid previous version sstables that were not yet garbage-collected
                                          .list()
                                          .keySet()
                                          .stream())
                       .collect(Collectors.toList());
    }

    @Test
    public void testMutateMetadata() throws Exception
    {
        // we need to make sure we write old version metadata in the format for that version
        for (String legacyVersion : legacyVersions)
        {
            logger.info("Loading legacy version: {}", legacyVersion);
            truncateLegacyTables(legacyVersion);
            loadLegacyTables(legacyVersion);
            CacheService.instance.invalidateKeyCache();

            for (ColumnFamilyStore cfs : Keyspace.open(LEGACY_TABLES_KEYSPACE).getColumnFamilyStores())
            {
                for (SSTableReader sstable : cfs.getLiveSSTables())
                {
                    sstable.descriptor.getMetadataSerializer().mutateStats(sstable.descriptor,
                                                                           stats -> stats.mutateRepairedInfo(RepairInfo.repairedAt(1234)));
                    sstable.reloadSSTableMetadata();
                    Assert.assertEquals(1234, sstable.repairInfo().repairedAt());
                    if (sstable.descriptor.version.hasPendingRepair())
                        assertFalse(sstable.repairInfo().isPending());
                }

                for (SSTableReader sstable : cfs.getLiveSSTables())
                {
                    UUID random = UUID.randomUUID();
                    sstable.descriptor.getMetadataSerializer().mutateStats(sstable.descriptor,
                                                                           stats -> stats.mutateRepairedInfo(RepairInfo.pendingRepair(random)));
                    sstable.reloadSSTableMetadata();
                    assertFalse(sstable.isRepaired());
                    if (sstable.descriptor.version.hasPendingRepair())
                        assertEquals(random, sstable.repairInfo().pendingRepair());
                }
            }
        }
    }

    @Test
    public void testMutateLevel() throws Exception
    {
        // we need to make sure we write old version metadata in the format for that version
        for (String legacyVersion : legacyVersions)
        {
            logger.info("Loading legacy version: {}", legacyVersion);
            truncateLegacyTables(legacyVersion);
            loadLegacyTables(legacyVersion);
            CacheService.instance.invalidateKeyCache();

            for (ColumnFamilyStore cfs : Keyspace.open(LEGACY_TABLES_KEYSPACE).getColumnFamilyStores())
            {
                for (SSTableReader sstable : cfs.getLiveSSTables())
                {
                    sstable.descriptor.getMetadataSerializer().mutateStats(sstable.descriptor, stats -> stats.mutateLevel(1234));
                    sstable.reloadSSTableMetadata();
                    Assert.assertEquals(1234, sstable.getSSTableLevel());
                }
            }
        }
    }

    private void doTestLegacyCqlTables() throws Exception
    {
        for (String legacyVersion : legacyVersions)
        {
            logger.info("Loading legacy version: {}", legacyVersion);
            truncateLegacyTables(legacyVersion);
            loadLegacyTables(legacyVersion);
            createAndVerifyIndex(legacyVersion);
            int startCount = invalidateCache();
            verifyRangeReads(legacyVersion);
            verifyReads(legacyVersion);
            verifyCache(legacyVersion, startCount);
            compactLegacyTables(legacyVersion);
        }
    }

    @Test
    public void testStreamLegacyCqlTables() throws Exception
    {
        for (String legacyVersion : legacyVersions)
        {
            streamLegacyTables(legacyVersion);
            verifyReads(legacyVersion);
        }
    }

    @Test
    public void testInaccurateSSTableMinMax() throws Exception
    {
        for (String legacyVersion : new String[]{"mc", "aa"})
        {
            QueryProcessor.executeInternal(String.format("CREATE TABLE legacy_tables.legacy_%s_inaccurate_min_max (k int, c1 int, c2 int, c3 int, v int, primary key (k, c1, c2, c3))", legacyVersion));
            loadLegacyTable(legacyVersion, "inaccurate_min_max");

        /*
         sstable has the following mutations:
            INSERT INTO legacy_tables.legacy_mc_inaccurate_min_max (k, c1, c2, c3, v) VALUES (100, 4, 4, 4, 4)
            DELETE FROM legacy_tables.legacy_mc_inaccurate_min_max WHERE k=100 AND c1<3
         */

            String query = String.format("SELECT * FROM legacy_tables.legacy_%s_inaccurate_min_max WHERE k=100 AND c1=1 AND c2=1", legacyVersion);
            List<Unfiltered> unfiltereds = SinglePartitionSliceCommandTest.getUnfilteredsFromSinglePartition(query);
            Assert.assertEquals(2, unfiltereds.size());
            Assert.assertTrue(unfiltereds.get(0).isRangeTombstoneMarker());
            Assert.assertTrue(((RangeTombstoneMarker) unfiltereds.get(0)).isOpen(false));
            Assert.assertTrue(unfiltereds.get(1).isRangeTombstoneMarker());
            Assert.assertTrue(((RangeTombstoneMarker) unfiltereds.get(1)).isClose(false));
        }
    }

    @Test
    public void testVerifyOldSimpleSSTables() throws IOException
    {
        verifyOldSSTables("simple");
    }

    @Test
    public void testVerifyOldTupleSSTables() throws IOException
    {
        verifyOldSSTables("tuple");
    }

    @Test
    public void testVerifyOldDroppedTupleSSTables() throws IOException
    {
        try {
            for (String legacyVersion : legacyVersions)
            {
                QueryProcessor.executeInternal(String.format("ALTER TABLE legacy_tables.legacy_%s_tuple DROP val", legacyVersion));
                QueryProcessor.executeInternal(String.format("ALTER TABLE legacy_tables.legacy_%s_tuple DROP val2", legacyVersion));
                QueryProcessor.executeInternal(String.format("ALTER TABLE legacy_tables.legacy_%s_tuple DROP val3", legacyVersion));
                // dropping non-frozen UDTs disabled, see AlterTableStatement.DropColumns.dropColumn(..)
                //QueryProcessor.executeInternal(String.format("ALTER TABLE legacy_tables.legacy_%s_tuple DROP val4", legacyVersion));
            }

            verifyOldSSTables("tuple");
        }
        finally
        {
            for (String legacyVersion : legacyVersions)
            {
                alterTableAddColumn(legacyVersion, "val frozen<tuple<set<int>,set<text>>>");
                alterTableAddColumn(legacyVersion, "val2 tuple<set<int>,set<text>>");
                try
                {
                    alterTableAddColumn(legacyVersion, String.format("val3 frozen<legacy_%s_tuple_udt>", legacyVersion));
                    throw new AssertionError(String.format("Against legacyVersion %s expected InvalidRequestException: Cannot re-add previously dropped column 'val3' of type frozen<legacy_da_tuple_udt>, incompatible with previous type frozen<tuple<frozen<tuple<text, text>>>>", legacyVersion));
                }
                catch (InvalidRequestException ex)
                {
                    // expected
                    // InvalidRequestException: Cannot re-add previously dropped column 'val3' of type frozen<legacy_da_tuple_udt>, incompatible with previous type frozen<tuple<frozen<tuple<text, text>>>>
                }
                // dropping non-frozen UDTs disabled, see AlterTableStatement.DropColumns.dropColumn(..)
                //alterTableAddColumn(legacyVersion, String.format("val4 legacy_%s_tuple_udt", legacyVersion));
            }
        }
    }

    private static void alterTableAddColumn(String legacyVersion, String column_definition)
    {
        QueryProcessor.executeInternal(String.format("ALTER TABLE legacy_tables.legacy_%s_tuple ADD %s", legacyVersion, column_definition));
    }

    private void verifyOldSSTables(String tableSuffix) throws IOException
    {
        for (String legacyVersion : legacyVersions)
        {
            ColumnFamilyStore cfs = Keyspace.open(LEGACY_TABLES_KEYSPACE).getColumnFamilyStore(String.format("legacy_%s_%s", legacyVersion, tableSuffix));
            loadLegacyTable(legacyVersion, tableSuffix);

            for (SSTableReader sstable : cfs.getLiveSSTables())
            {
                try (Verifier verifier = new Verifier(cfs, sstable, false, Verifier.options().checkVersion(true).build()))
                {
                    verifier.verify();
                    if (!sstable.descriptor.version.isLatestVersion())
                        fail("Verify should throw RuntimeException for old sstables "+sstable);
                }
                catch (RuntimeException e)
                {}
            }
            // make sure we don't throw any exception if not checking version:
            for (SSTableReader sstable : cfs.getLiveSSTables())
            {
                try (Verifier verifier = new Verifier(cfs, sstable, false, Verifier.options().checkVersion(false).build()))
                {
                    verifier.verify();
                }
                catch (Throwable e)
                {
                    fail("Verify should throw RuntimeException for old sstables "+sstable);
                }
            }
        }
    }

    private void streamLegacyTables(String legacyVersion) throws Exception
    {
        logger.info("Streaming legacy version {}{}", legacyVersion);
        streamLegacyTable("legacy_%s_simple", legacyVersion);
        streamLegacyTable("legacy_%s_simple_counter", legacyVersion);
        streamLegacyTable("legacy_%s_clust", legacyVersion);
        streamLegacyTable("legacy_%s_clust_counter", legacyVersion);
        try
        {
            streamLegacyTable("legacy_%s_tuple", legacyVersion);

            assert !(legacyVersion.startsWith("m") && Lists.newArrayList("me", "mb").contains(legacyVersion))
                : String.format("Streaming unfixed tables (%s == me|mb) containing non-frozen UDTs is expected to fail. As they must be fixed before streaming.", legacyVersion);
        }
        catch (ExecutionException ex)
        {
            // StreamException is expected for me|mb containing non-frozen UDTs
            if (legacyVersion.startsWith("m") && Lists.newArrayList("me", "mb").contains(legacyVersion) && ex.getCause() instanceof StreamException)
                return;
            throw ex;
        }
    }

    private void streamLegacyTable(String tablePattern, String legacyVersion) throws Exception
    {
        String table = String.format(tablePattern, legacyVersion);
        Descriptor descriptor = getDescriptor(legacyVersion, table);
        if (null != descriptor)
        {
            SSTableReader sstable = SSTableReader.open(getDescriptor(legacyVersion, table));
            IPartitioner p = sstable.getPartitioner();
            List<Range<Token>> ranges = new ArrayList<>();
            ranges.add(new Range<>(p.getMinimumToken(), p.getToken(ByteBufferUtil.bytes("100"))));
            ranges.add(new Range<>(p.getToken(ByteBufferUtil.bytes("100")), p.getMinimumToken()));
            List<SSTableStreamingSections> streams = Lists.newArrayList(new SSTableStreamingSections(sstable.ref(), ranges));
            new StreamPlan(StreamParameters.forTest()).transferFiles(FBUtilities.getBroadcastAddress(), streams).execute().get();
        }
    }

    private static void truncateLegacyTables(String legacyVersion)
    {
        logger.info("Truncating legacy version {}", legacyVersion);
        Keyspace.open(LEGACY_TABLES_KEYSPACE).getColumnFamilyStore(String.format("legacy_%s_simple", legacyVersion)).truncateBlocking();
        Keyspace.open(LEGACY_TABLES_KEYSPACE).getColumnFamilyStore(String.format("legacy_%s_simple_counter", legacyVersion)).truncateBlocking();
        Keyspace.open(LEGACY_TABLES_KEYSPACE).getColumnFamilyStore(String.format("legacy_%s_clust", legacyVersion)).truncateBlocking();
        Keyspace.open(LEGACY_TABLES_KEYSPACE).getColumnFamilyStore(String.format("legacy_%s_clust_counter", legacyVersion)).truncateBlocking();
        Keyspace.open(LEGACY_TABLES_KEYSPACE).getColumnFamilyStore(String.format("legacy_%s_tuple", legacyVersion)).truncateBlocking();

        dropIndexes(legacyVersion);
    }

    private static List<Descriptor> downgradeLegacyTables(String legacyVersion, boolean keepGeneration)
    {
        return regradeLegacyTables(legacyVersion, false, keepGeneration);
    }

    private static List<Descriptor> upgradeLegacyTables(String legacyVersion, boolean keepGeneration)
    {
        return regradeLegacyTables(legacyVersion, true, keepGeneration);
    }

    private static List<Descriptor> regradeLegacyTables(String legacyVersion, boolean upgrade, boolean keepGeneration)
    {
        logger.info("{}grading legacy version {}", upgrade ? "Up" : "Down", legacyVersion);
        dropIndexes(legacyVersion);

        List<ColumnFamilyStore> cfs = Arrays.asList(regradeLegacyTable("legacy_%s_simple", legacyVersion, upgrade, keepGeneration),
                                                    regradeLegacyTable("legacy_%s_simple_counter", legacyVersion, upgrade, keepGeneration),
                                                    regradeLegacyTable("legacy_%s_clust", legacyVersion, upgrade, keepGeneration),
                                                    regradeLegacyTable("legacy_%s_clust_counter", legacyVersion, upgrade, keepGeneration),
                                                    regradeLegacyTable("legacy_%s_tuple", legacyVersion, upgrade, keepGeneration));

        CacheService.instance.invalidateKeyCache();
        CacheService.instance.invalidateCounterCache();
        CacheService.instance.invalidateRowCache();

        Version version = targetVersionFor(upgrade);

        List<Descriptor> regradedDescriptors = new ArrayList<>();

        for (ColumnFamilyStore cf : cfs)
        {
            // validate that the written sstables have the expected version
            for (SSTableReader live : cf.getLiveSSTables())
                assertEquals(cf.toString() + " " + live.descriptor.toString(), version, live.descriptor.version);

            Set<Descriptor> descriptors = cf.getLiveSSTables().stream().map(r -> r.descriptor).collect(Collectors.toSet());

            // Reload SSTables so all components are reloaded from disk
            // This is necessary to get the sstables being re-read - otherwise some sstable
            // components (like the bloom filter) will not be deserialized, as the new SSTableReader just gets
            // those components (e.g. bloom filter) that were used during serialization.
            // This construct is necessary to expose DB-2981
            cf.clearUnsafe();

            List<Descriptor> cfDescriptors = fetchDescriptors(Collections.singletonList(cf));
            regradedDescriptors.addAll(cfDescriptors);

            // the restored sstables must be the same as the regraded ones
            assertEquals(descriptors, new java.util.HashSet<>(cfDescriptors));

            cf.loadNewSSTables(false);

            // note: the generation number of the sstables has changed after 'loadNewSSTables'

            // make sure no "old" sstable sneaked in
            assertEquals(descriptors.size(), cf.getLiveSSTables().stream().map(r -> r.descriptor).count());
        }

        return regradedDescriptors;
    }

    private static ColumnFamilyStore regradeLegacyTable(String tablePattern, String legacyVersion, boolean upgrade, boolean keepGeneration)
    {
        String table = String.format(tablePattern, legacyVersion);

        logger.info("Rewriting legacy table {}", table);

        ColumnFamilyStore cfs = Keyspace.open(LEGACY_TABLES_KEYSPACE).getColumnFamilyStore(table);

        Version version = targetVersionFor(upgrade);

        Util.rewriteToFormat(cfs, version, upgrade, false, keepGeneration);

        LifecycleTransaction.waitForDeletions();

        return cfs;
    }

    private static Version targetVersionFor(boolean upgrade)
    {
        return upgrade ? SSTableFormat.latestVersion()
                       : SSTableFormat.ossDowngradeVersion();
    }

    private static void dropIndexes(String legacyVersion)
    {
        String keyspace = LEGACY_TABLES_KEYSPACE;
        String table = String.format("legacy_%s_simple", legacyVersion);
        String index = table + "_val_idx";
        QueryProcessor.executeInternal(String.format("DROP INDEX IF EXISTS %s.%s", keyspace, index));
        LifecycleTransaction.waitForDeletions();
    }

    private static void compactLegacyTables(String legacyVersion) throws Exception
    {
        logger.info("Compacting legacy version {}", legacyVersion);
        Keyspace.open(LEGACY_TABLES_KEYSPACE).getColumnFamilyStore(String.format("legacy_%s_simple", legacyVersion)).forceMajorCompaction();
        Keyspace.open(LEGACY_TABLES_KEYSPACE).getColumnFamilyStore(String.format("legacy_%s_simple_counter", legacyVersion)).forceMajorCompaction();
        Keyspace.open(LEGACY_TABLES_KEYSPACE).getColumnFamilyStore(String.format("legacy_%s_clust", legacyVersion)).forceMajorCompaction();
        Keyspace.open(LEGACY_TABLES_KEYSPACE).getColumnFamilyStore(String.format("legacy_%s_clust_counter", legacyVersion)).forceMajorCompaction();
        Keyspace.open(LEGACY_TABLES_KEYSPACE).getColumnFamilyStore(String.format("legacy_%s_tuple", legacyVersion)).forceMajorCompaction();
    }

    private static List<ColumnFamilyStore> loadLegacyTables(String legacyVersion) throws Exception
    {
        logger.info("Preparing legacy version {}", legacyVersion);
        return Arrays.asList(loadLegacyTable(legacyVersion, "simple"),
                             loadLegacyTable(legacyVersion, "simple_counter"),
                             loadLegacyTable(legacyVersion, "clust"),
                             loadLegacyTable(legacyVersion, "clust_counter"),
                             loadLegacyTable(legacyVersion, "tuple"));
    }

    private static int invalidateCache()
    {
        CacheService.instance.invalidateKeyCache();
        return CacheService.instance.keyCache.size();
    }

    private static void verifyCache(String legacyVersion, int startCount) throws InterruptedException, java.util.concurrent.ExecutionException
    {
        if (!usesKeyCache(legacyVersion))
            return;

        //For https://issues.apache.org/jira/browse/CASSANDRA-10778
        //Validate whether the key cache successfully saves in the presence of old keys as
        //well as loads the correct number of keys
        int endCount = CacheService.instance.keyCache.size();
        assertTrue(endCount > startCount);
        CacheService.instance.keyCache.submitWrite(Integer.MAX_VALUE).get();
        CacheService.instance.invalidateKeyCache();
        Assert.assertEquals(startCount, CacheService.instance.keyCache.size());
        CacheService.instance.keyCache.loadSaved();
        Assert.assertEquals(endCount, CacheService.instance.keyCache.size());
    }

    private static void verifyRangeReads(String legacyVersion)
    {
        readSimpleTable(legacyVersion);
        readSimpleCounterTable(legacyVersion);

        readClusteringTable(legacyVersion);
        readClusteringCounterTable(legacyVersion);
    }

    private static void verifyReads(String legacyVersion)
    {
        for (int ck = 0; ck < 50; ck++)
        {
            String ckValue = Integer.toString(ck) + longString;
            for (int pk = 0; pk < 5; pk++)
            {
                logger.debug("for pk={} ck={}", pk, ck);

                String pkValue = Integer.toString(pk);
                if (ck == 0)
                {
                    readSimpleTable(legacyVersion, pkValue);
                    readSimpleCounterTable(legacyVersion, pkValue);
                }

                readClusteringTable(legacyVersion, ck, ckValue, pkValue);
                readClusteringCounterTable(legacyVersion, ckValue, pkValue);
            }
        }
    }

    private static void readClusteringCounterTable(String legacyVersion, String ckValue, String pkValue)
    {
        logger.debug("Read legacy_{}_clust_counter", legacyVersion);
        UntypedResultSet rs;
        rs = QueryProcessor.executeInternal(String.format("SELECT val FROM legacy_tables.legacy_%s_clust_counter WHERE pk=? AND ck=?", legacyVersion), pkValue, ckValue);
        Assert.assertNotNull(rs);
        Assert.assertEquals(String.format("Read legacy_%s_clust_counter", legacyVersion), 1, rs.size());
        Assert.assertEquals(String.format("Read legacy_%s_clust_counter", legacyVersion), 1L, rs.one().getLong("val"));
    }

    private static void readClusteringCounterTable(String legacyVersion)
    {
        logger.debug("Read legacy_{}_clust_counter", legacyVersion);
        UntypedResultSet rs;
        rs = QueryProcessor.executeInternal(String.format("SELECT * FROM legacy_tables.legacy_%s_clust_counter", legacyVersion));
        assertLegacyCounterResults(250, rs);

        rs = QueryProcessor.executeInternal(String.format("SELECT val FROM legacy_tables.legacy_%s_clust_counter", legacyVersion));
        assertLegacyCounterResults(250, rs);

        rs = QueryProcessor.executeInternal(String.format("SELECT val FROM legacy_tables.legacy_%s_clust_counter where pk >= '1' and pk < '4' ALLOW FILTERING",
                                                          legacyVersion));
        assertLegacyCounterResults(150, rs);

        rs = QueryProcessor.executeInternal(String.format("SELECT val FROM legacy_tables.legacy_%s_clust_counter where pk > '1' and pk <= '4' ALLOW FILTERING",
                                                          legacyVersion));
        assertLegacyCounterResults(150, rs);
    }

    private static void readClusteringTable(String legacyVersion, int ck, String ckValue, String pkValue)
    {
        logger.debug("Read legacy_{}_clust", legacyVersion);
        UntypedResultSet rs;
        rs = QueryProcessor.executeInternal(String.format("SELECT val FROM legacy_tables.legacy_%s_clust WHERE pk=? AND ck=?", legacyVersion), pkValue, ckValue);
        assertLegacyClustRows(1, rs);

        String ckValue2 = Integer.toString(ck < 10 ? 40 : ck - 1) + longString;
        String ckValue3 = Integer.toString(ck > 39 ? 10 : ck + 1) + longString;
        rs = QueryProcessor.executeInternal(String.format("SELECT val FROM legacy_tables.legacy_%s_clust WHERE pk=? AND ck IN (?, ?, ?)", legacyVersion), pkValue, ckValue, ckValue2, ckValue3);
        assertLegacyClustRows(3, rs);
    }

    private static void readClusteringTable(String legacyVersion)
    {
        logger.debug("Read legacy_{}_clust", legacyVersion);
        UntypedResultSet rs;
        rs = QueryProcessor.executeInternal(String.format("SELECT * FROM legacy_tables.legacy_%s_clust", legacyVersion));
        assertLegacyClustRows(250, rs);

        rs = QueryProcessor.executeInternal(String.format("SELECT val FROM legacy_tables.legacy_%s_clust", legacyVersion));
        assertLegacyClustRows(250, rs);

        rs = QueryProcessor.executeInternal(String.format("SELECT val FROM legacy_tables.legacy_%s_clust where pk >= '1' and pk < '4' ALLOW FILTERING",
                                                          legacyVersion));
        assertLegacyClustRows(150, rs);

        rs = QueryProcessor.executeInternal(String.format("SELECT val FROM legacy_tables.legacy_%s_clust where pk > '1' and pk <= '4' ALLOW FILTERING",
                                                          legacyVersion));
        assertLegacyClustRows(150, rs);
    }

    private static void readSimpleCounterTable(String legacyVersion, String pkValue)
    {
        logger.debug("Read legacy_{}_simple_counter", legacyVersion);
        UntypedResultSet rs;
        rs = QueryProcessor.executeInternal(String.format("SELECT val FROM legacy_tables.legacy_%s_simple_counter WHERE pk=?", legacyVersion), pkValue);
        Assert.assertNotNull(rs);
        Assert.assertEquals(1, rs.size());
        Assert.assertEquals(1L, rs.one().getLong("val"));
    }

    private static void readSimpleCounterTable(String legacyVersion)
    {
        logger.debug("Read full legacy_{}_simple_counter", legacyVersion);
        UntypedResultSet rs;
        rs = QueryProcessor.executeInternal(String.format("SELECT * FROM legacy_tables.legacy_%s_simple_counter", legacyVersion));
        assertLegacyCounterResults(5, rs);

        rs = QueryProcessor.executeInternal(String.format("SELECT val FROM legacy_tables.legacy_%s_simple_counter", legacyVersion));
        assertLegacyCounterResults(5, rs);

        rs = QueryProcessor.executeInternal(String.format("SELECT * FROM legacy_tables.legacy_%s_simple_counter where pk >= '1' and pk < '4' ALLOW FILTERING",
                                                          legacyVersion));

        rs = QueryProcessor.executeInternal(String.format("SELECT * FROM legacy_tables.legacy_%s_simple_counter where pk > '1' and pk <= '4' ALLOW FILTERING",
                                                          legacyVersion));
        assertLegacyCounterResults(3, rs);
    }

    private static void readSimpleTable(String legacyVersion, String pkValue)
    {
        logger.debug("Read simple: legacy_{}_simple", legacyVersion);
        UntypedResultSet rs;
        rs = QueryProcessor.executeInternal(String.format("SELECT val FROM legacy_tables.legacy_%s_simple WHERE pk=?", legacyVersion), pkValue);
        Assert.assertNotNull(rs);
        Assert.assertEquals(1, rs.size());
        Assert.assertEquals("foo bar baz", rs.one().getString("val"));
    }

    private static void readSimpleTable(String legacyVersion)
    {
        logger.debug("Read full simple: legacy_{}_simple", legacyVersion);
        UntypedResultSet rs;
        rs = QueryProcessor.executeInternal(String.format("SELECT * FROM legacy_tables.legacy_%s_simple", legacyVersion));
        assertLegacySimpleRows(5, rs);

        rs = QueryProcessor.executeInternal(String.format("SELECT val FROM legacy_tables.legacy_%s_simple", legacyVersion));
        assertLegacySimpleRows(5, rs);

        rs = QueryProcessor.executeInternal(String.format("SELECT val FROM legacy_tables.legacy_%s_simple where pk >= '1' and pk < '4' ALLOW FILTERING", legacyVersion));
        assertLegacySimpleRows(3, rs);

        rs = QueryProcessor.executeInternal(String.format("SELECT val FROM legacy_tables.legacy_%s_simple where pk > '1' and pk <= '4' ALLOW FILTERING", legacyVersion));
        assertLegacySimpleRows(3, rs);
    }

    private static void createKeyspace()
    {
        QueryProcessor.executeInternal("CREATE KEYSPACE legacy_tables WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '1'}");
    }

    private static void dropKeyspace()
    {
        QueryProcessor.executeInternal("DROP KEYSPACE IF EXISTS legacy_tables");
    }

    private static void createTables(String legacyVersion)
    {
        QueryProcessor.executeInternal(String.format("CREATE TABLE legacy_tables.legacy_%s_simple (pk text PRIMARY KEY, val text)", legacyVersion));
        QueryProcessor.executeInternal(String.format("CREATE TABLE legacy_tables.legacy_%s_simple_counter (pk text PRIMARY KEY, val counter)", legacyVersion));
        QueryProcessor.executeInternal(String.format("CREATE TABLE legacy_tables.legacy_%s_clust (pk text, ck text, val text, PRIMARY KEY (pk, ck))", legacyVersion));
        QueryProcessor.executeInternal(String.format("CREATE TABLE legacy_tables.legacy_%s_clust_counter (pk text, ck text, val counter, PRIMARY KEY (pk, ck))", legacyVersion));

        QueryProcessor.executeInternal(String.format("CREATE TYPE legacy_tables.legacy_%s_tuple_udt (name tuple<text,text>)", legacyVersion));

        if (legacyVersion.startsWith("m"))
        {
            // sstable formats possibly from 3.0.x would have had a schema with everything frozen
            QueryProcessor.executeInternal(String.format("CREATE TABLE legacy_tables.legacy_%1$s_tuple (pk text PRIMARY KEY, " +
                "val frozen<tuple<set<int>,set<text>>>, val2 frozen<tuple<set<int>,set<text>>>, val3 frozen<legacy_%1$s_tuple_udt>, val4 frozen<legacy_%1$s_tuple_udt>, extra text)", legacyVersion));
        }
        else
        {
            QueryProcessor.executeInternal(String.format("CREATE TABLE legacy_tables.legacy_%1$s_tuple (pk text PRIMARY KEY, " +
                "val frozen<tuple<set<int>,set<text>>>, val2 tuple<set<int>,set<text>>, val3 frozen<legacy_%1$s_tuple_udt>, val4 legacy_%1$s_tuple_udt, extra text)", legacyVersion));
        }
    }

    private static void createAndVerifyIndex(String legacyVersion) throws InterruptedException
    {
        String keyspace = LEGACY_TABLES_KEYSPACE;
        String table = String.format("legacy_%s_simple", legacyVersion);
        String index = table + "_val_idx";
        QueryProcessor.executeInternal(String.format("CREATE INDEX ON %s.%s(val)", keyspace, table));
        boolean verified = false;
        for (int j = 0; j < 10; j++)
        {
            List<String> indexes = TPCUtils.blockingGet(SystemKeyspace.getBuiltIndexes(keyspace, Collections.singleton(index)));
            verified = indexes.size() == 1 && indexes.get(0).equals(index);
            if (verified)
                break;
            else
                Thread.sleep(1000);
        }
        assertTrue(String.format("Index %s is not built!", index), verified);
    }

    private static void truncateTables(String legacyVersion)
    {
        QueryProcessor.executeInternal(String.format("TRUNCATE legacy_tables.legacy_%s_simple", legacyVersion));
        QueryProcessor.executeInternal(String.format("TRUNCATE legacy_tables.legacy_%s_simple_counter", legacyVersion));
        QueryProcessor.executeInternal(String.format("TRUNCATE legacy_tables.legacy_%s_clust", legacyVersion));
        QueryProcessor.executeInternal(String.format("TRUNCATE legacy_tables.legacy_%s_clust_counter", legacyVersion));
        QueryProcessor.executeInternal(String.format("TRUNCATE legacy_tables.legacy_%s_tuple", legacyVersion));

        CacheService.instance.invalidateCounterCache();
        CacheService.instance.invalidateKeyCache();

        LifecycleTransaction.waitForDeletions();
    }

    private static void assertLegacyCounterResults(int numExpected, UntypedResultSet rs)
    {
        Assert.assertNotNull(rs);
        Assert.assertEquals(numExpected, rs.size());

        for (UntypedResultSet.Row row : rs)
            Assert.assertEquals(1L, row.getLong("val"));
    }

    private static void assertLegacySimpleRows(int count, UntypedResultSet rs)
    {
        Assert.assertNotNull(rs);
        Assert.assertEquals(count, rs.size());

        for (int i = 0; i < count; i++)
        {
            for (UntypedResultSet.Row row : rs)
            {
                Assert.assertEquals("foo bar baz", row.getString("val"));
            }
        }
    }

    private static void assertLegacyClustRows(int count, UntypedResultSet rs)
    {
        Assert.assertNotNull(rs);
        Assert.assertEquals(count, rs.size());
        for (int i = 0; i < count; i++)
        {
            for (UntypedResultSet.Row r : rs)
            {
                Assert.assertEquals(128, r.getString("val").length());
            }
        }
    }

    private static ColumnFamilyStore loadLegacyTable(String legacyVersion, String tableSuffix) throws IOException
    {
        String table = String.format("legacy_%s_%s", legacyVersion, tableSuffix);
        File tableDir = getTableDir(legacyVersion, table);
        Preconditions.checkNotNull(tableDir, tableDir.getName() + " must exist");
        Preconditions.checkState(tableDir.isDirectory(), tableDir.getName() + " must be a directory");
        // ignore if no sstables are in this legacyVersion directory
        Arrays.stream(tableDir.listFiles()).iterator().forEachRemaining(f -> logger.info(f.toString()));
        if (0 == tableDir.listFiles((dir, name) -> name.endsWith(".db")).length)
            return null;

        logger.info("Loading legacy table {}", table);

        ColumnFamilyStore cfs = Keyspace.open(LEGACY_TABLES_KEYSPACE).getColumnFamilyStore(table);

        for (File cfDir : cfs.getDirectories().getCFDirectories())
        {
            copySstablesToTestData(legacyVersion, table, cfDir);
        }

        if (legacyVersion.startsWith("m") && legacyVersion.compareTo("me") <= 0)
        {
            // sstables <= me are potentially broken, pretend offline upgrade where the user ran the scrub's header fix
            FBUtilities.setPreviousReleaseVersionString("3.0.25");
            SSTableHeaderFix.fixNonFrozenUDTIfUpgradeFrom30();
        }

        cfs.loadNewSSTables();

        cfs.disableAutoCompaction(); // disable autocompaction on legacy tables to avoid interfering with tests

        return cfs;
    }

    /**
     * Generates sstables for CQL tables (see {@link #createTables(String)}) in <i>current</i>
     * sstable format (version) into {@code test/data/legacy-sstables/VERSION}, where
     * {@code VERSION} matches {@link Version#getVersion() SSTableFormat.current().getLatestVersion().getVersion()}.
     *
     * Sequence numbers are changed to represent the C* version used when creating the SSTable.
     * <p>
     * Run this test alone (e.g. from your IDE) when a new version is introduced or format changed
     * during development. I.e. remove the {@code @Ignore} annotation temporarily.
     * </p>
     */
    @Ignore
    //@Test
    public void testGenerateSstables() throws Throwable
    {
        Random rand = new Random();
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 128; i++)
        {
            sb.append((char) ('a' + rand.nextInt(26)));
        }
        String randomString = sb.toString();

        for (int pk = 0; pk < 5; pk++)
        {
            String valPk = Integer.toString(pk);
            QueryProcessor.executeInternal(String.format("INSERT INTO legacy_tables.legacy_%s_simple (pk, val) VALUES ('%s', '%s')",
                                                         SSTableFormat.current().getLatestVersion(), valPk, "foo bar baz"));

            QueryProcessor.executeInternal(String.format("UPDATE legacy_tables.legacy_%s_simple_counter SET val = val + 1 WHERE pk = '%s'",
                                                         SSTableFormat.current().getLatestVersion(), valPk));

            QueryProcessor.executeInternal(
                String.format("INSERT INTO legacy_tables.legacy_%s_tuple (pk, val, val2, val3, val4, extra)"
                        + " VALUES ('%s', ({1,2,3},{'a','b','c'}), ({1,2,3},{'a','b','c'}), {name: ('abc','def')}, {name: ('abc','def')}, '%s')",
                    SSTableFormat.current().getLatestVersion(), valPk, randomString));

            for (int ck = 0; ck < 50; ck++)
            {
                String valCk = Integer.toString(ck);

                QueryProcessor.executeInternal(String.format("INSERT INTO legacy_tables.legacy_%s_clust (pk, ck, val) VALUES ('%s', '%s', '%s')",
                                                             SSTableFormat.current().getLatestVersion(), valPk, valCk + longString, randomString));

                QueryProcessor.executeInternal(String.format("UPDATE legacy_tables.legacy_%s_clust_counter SET val = val + 1 WHERE pk = '%s' AND ck='%s'",
                                                             SSTableFormat.current().getLatestVersion(), valPk, valCk + longString));
            }
        }

        StorageService.instance.forceKeyspaceFlush(LEGACY_TABLES_KEYSPACE);

        File ksDir = new File(LEGACY_SSTABLE_ROOT, String.format("%s/legacy_tables", SSTableFormat.current().getLatestVersion()));
        ksDir.mkdirs();

        copySstablesFromTestData(SSTableFormat.current().getLatestVersion(), "legacy_%s_simple", ksDir);
        copySstablesFromTestData(SSTableFormat.current().getLatestVersion(), "legacy_%s_simple_counter", ksDir);
        copySstablesFromTestData(SSTableFormat.current().getLatestVersion(), "legacy_%s_clust", ksDir);
        copySstablesFromTestData(SSTableFormat.current().getLatestVersion(), "legacy_%s_clust_counter", ksDir);
        copySstablesFromTestData(SSTableFormat.current().getLatestVersion(), "legacy_%s_tuple", ksDir);
    }

    public static void copySstablesFromTestData(Version legacyVersion, String tablePattern, File ksDir) throws IOException
    {
        copySstablesFromTestData(legacyVersion, tablePattern, ksDir, LEGACY_TABLES_KEYSPACE);
    }

    public static void copySstablesFromTestData(Version legacyVersion, String tablePattern, File ksDir, String ks) throws IOException
    {
        String table = String.format(tablePattern, legacyVersion);
        File cfDir = new File(ksDir, table);
        cfDir.mkdir();

        for (File srcDir : Keyspace.open(LEGACY_TABLES_KEYSPACE).getColumnFamilyStore(table).getDirectories().getCFDirectories())
        {
            for (File file : srcDir.listFiles())
            {
                // Sequence IDs represent the C* version used when creating the SSTable, i.e. with #testGenerateSstables() (if not uuid based)
                String newSeqId = FBUtilities.getReleaseVersionString().split("-")[0].replaceAll("[^0-9]", "");
                File target = new File(cfDir, file.getName().replace(legacyVersion + "-1-", legacyVersion + "-" + newSeqId + "-"));
                copyFile(cfDir, file, target);
            }
        }
    }

    private static void copySstablesToTestData(String legacyVersion, String table, File cfDir) throws IOException
    {
        File tableDir = getTableDir(legacyVersion, table);
        assertTrue("The table directory " + tableDir + " was not found (or not a directory)", tableDir.isDirectory());
        for (File file : tableDir.listFiles())
            copyFile(cfDir, file);
    }

    private static File getTableDir(String legacyVersion, String table)
    {
        return new File(LEGACY_SSTABLE_ROOT, String.format("%s/legacy_tables/%s", legacyVersion, table));
    }

    private static void copyFile(File cfDir, File file) throws IOException
    {
        copyFile(cfDir, file,  new File(cfDir, file.getName()));
    }

    public static void copyFile(File cfDir, File file, File target) throws IOException
    {
        byte[] buf = new byte[65536];
        if (file.isFile())
        {
            int rd;
            try (FileInputStream is = new FileInputStream(file);
                 FileOutputStream os = new FileOutputStream(target);) {
                while ((rd = is.read(buf)) >= 0)
                    os.write(buf, 0, rd);
            }
        }
    }
}
