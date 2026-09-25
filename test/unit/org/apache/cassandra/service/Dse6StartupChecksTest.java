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

package org.apache.cassandra.service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.InternodeCompatibilityMode;
import org.apache.cassandra.config.StartupChecksOptions;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.io.util.File;

import static org.apache.cassandra.config.CassandraRelevantProperties.INTERNODE_COMPATIBILITY_MODE_IGNORE_DSE_PEERS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The two startup checks of the DSE 6 compatibility mode: what {@code DSE_6} refuses to find on disk, the
 * upgrade marker it writes, and the refusal of {@code NONE} while the marker exists.
 */
public class Dse6StartupChecksTest
{
    private static final StartupChecksOptions OPTIONS = new StartupChecksOptions();
    private Path sstableDir;
    private Path commitLogDir;
    private InternodeCompatibilityMode modeBefore;

    @BeforeClass
    public static void init()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Before
    public void setUp() throws IOException
    {
        modeBefore = DatabaseDescriptor.getInternodeCompatibilityMode();
        File dataDir = DatabaseDescriptor.getAllDataFileLocations()[0];
        sstableDir = Paths.get(dataDir.absolutePath(), "dse6checks", "t-269b3740b8d411f1acb39d12a1a4d70a");
        Files.createDirectories(sstableDir);
        commitLogDir = DatabaseDescriptor.getCommitLogLocation().toPath();
        Files.createDirectories(commitLogDir);
        DseUpgradeMarker.delete();
    }

    @After
    public void tearDown() throws IOException
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(modeBefore);
        new File(sstableDir.getParent()).deleteRecursive();
        for (String name : new String[]{ "CommitLog-8-1.log", "CommitLog-7-1.log", "CommitLog-680-1.log" })
            Files.deleteIfExists(commitLogDir.resolve(name));
        DseUpgradeMarker.delete();
    }

    private void touch(Path dir, String... names) throws IOException
    {
        for (String name : names)
            Files.write(dir.resolve(name), new byte[0]);
    }

    private static void dse6()
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
    }

    private static void none()
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.NONE);
    }

    @Test
    public void artefactCheckIsSilentInNoneMode() throws Exception
    {
        none();
        touch(sstableDir, "cc-1-bti-Data.db", "cc-1-bti-TOC.txt", "nb-2-big-Data.db");
        touch(commitLogDir, "CommitLog-8-1.log");
        StartupChecks.checkDse6Artefacts.execute(OPTIONS);
        assertThat(DseUpgradeMarker.exists()).isFalse();
    }

    @Test
    public void dse6AcceptsWhatDseReadsAndWritesTheMarker() throws Exception
    {
        dse6();
        // trie bb and big me with numeric generations, DSE's own commit log version and the 4.0 one HCD_1 writes
        touch(sstableDir, "bb-1-bti-Data.db", "bb-1-bti-TOC.txt", "aa-2-bti-Data.db", "me-3-big-Data.db");
        touch(commitLogDir, "CommitLog-680-1.log", "CommitLog-7-1.log");
        StartupChecks.checkDse6Artefacts.execute(OPTIONS);
        assertThat(DseUpgradeMarker.exists()).isTrue();
        assertThat(Files.readString(DseUpgradeMarker.path())).contains("DSE 6 in-place upgrade in progress");
        // idempotent: a second start keeps the marker
        StartupChecks.checkDse6Artefacts.execute(OPTIONS);
        assertThat(DseUpgradeMarker.exists()).isTrue();
    }

    @Test
    public void dse6RefusesNewerTrieVersion() throws Exception
    {
        dse6();
        touch(sstableDir, "bb-1-bti-Data.db", "cc-2-bti-Data.db", "cc-2-bti-TOC.txt");
        assertThatThrownBy(() -> StartupChecks.checkDse6Artefacts.execute(OPTIONS))
        .isInstanceOf(StartupException.class)
        .hasMessageContaining("cannot enter internode_compatibility_mode DSE_6: the node already ran without it")
        .hasMessageContaining("cc-2-bti-Data.db")
        .hasMessageNotContaining("bb-1-bti-Data.db");
        assertThat(DseUpgradeMarker.exists()).isFalse();
    }

    @Test
    public void dse6RefusesNewerBigVersionAndUuidIds() throws Exception
    {
        dse6();
        touch(sstableDir, "nb-1-big-Data.db", "bb-3h43_18di_43ocw25niiw1m23p1r-bti-Data.db");
        assertThatThrownBy(() -> StartupChecks.checkDse6Artefacts.execute(OPTIONS))
        .isInstanceOf(StartupException.class)
        .hasMessageContaining("nb-1-big-Data.db")
        .hasMessageContaining("bb-3h43_18di_43ocw25niiw1m23p1r-bti-Data.db");
    }

    @Test
    public void dse6RefusesNewerCommitLogSegments() throws Exception
    {
        dse6();
        touch(commitLogDir, "CommitLog-8-1.log");
        assertThatThrownBy(() -> StartupChecks.checkDse6Artefacts.execute(OPTIONS))
        .isInstanceOf(StartupException.class)
        .hasMessageContaining("CommitLog-8-1.log");
    }

    @Test
    public void dse6IgnoresSnapshotsAndBackups() throws Exception
    {
        dse6();
        Path snapshots = sstableDir.resolve("snapshots").resolve("pre-upgrade");
        Path backups = sstableDir.resolve("backups");
        Files.createDirectories(snapshots);
        Files.createDirectories(backups);
        touch(snapshots, "cc-1-bti-Data.db");
        touch(backups, "nb-1-big-Data.db");
        StartupChecks.checkDse6Artefacts.execute(OPTIONS);
    }

    @Test
    public void noneIsRefusedWhileTheMarkerExists() throws Exception
    {
        none();
        DseUpgradeMarker.writeIfAbsent();
        assertThatThrownBy(() -> StartupChecks.checkDsePeersWithoutFlag.execute(OPTIONS))
        .isInstanceOf(StartupException.class)
        .hasMessageContaining("internode_compatibility_mode is NONE but the DSE 6 upgrade marker")
        .hasMessageContaining(DseUpgradeMarker.FILE_NAME)
        .hasMessageContaining("ignore_dse_peers=true");
    }

    @Test
    public void noneIsAcceptedWithoutTheMarkerOrWithTheOverride() throws Exception
    {
        none();
        StartupChecks.checkDsePeersWithoutFlag.execute(OPTIONS);
        DseUpgradeMarker.writeIfAbsent();
        try (WithProperties properties = new WithProperties().set(INTERNODE_COMPATIBILITY_MODE_IGNORE_DSE_PEERS, true))
        {
            StartupChecks.checkDsePeersWithoutFlag.execute(OPTIONS);
        }
    }

    @Test
    public void dse6IsNotRefusedByTheMarker() throws Exception
    {
        dse6();
        DseUpgradeMarker.writeIfAbsent();
        StartupChecks.checkDsePeersWithoutFlag.execute(OPTIONS);
    }
}
