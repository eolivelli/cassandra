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
import java.util.List;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.InternodeCompatibilityMode;
import org.apache.cassandra.config.StartupChecksOptions;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.nodes.CC4UpgradeNodesPersistence;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.nodes.PeerInfo;
import org.apache.cassandra.service.Dse6SaiVersionPin.StoredRelease;
import org.apache.cassandra.utils.CassandraVersion;

import static org.apache.cassandra.config.CassandraRelevantProperties.INTERNODE_COMPATIBILITY_MODE_IGNORE_SAI_VERSION_PIN;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_CURRENT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The startup check of {@code internode_compatibility_mode: DSE_6} that requires the SAI on-disk version to be pinned to
 * the one the cluster's DSE release writes ({@link Dse6SaiVersionPin}): each rule on the DSE 6 releases the check is
 * given, then the whole check, which reads them from {@code nodes/local} (the DSE fixtures), {@code system.local} and the
 * saved peers.
 */
public class Dse6SaiVersionPinTest
{
    private static final StartupChecksOptions OPTIONS = new StartupChecksOptions();
    private static final String DSE_68 = DseVersion.DSE_6_8_65.releaseVersion;
    private static final String DSE_69 = DseVersion.DSE_6_9_26.releaseVersion;
    private static final String KEY = SAI_CURRENT_VERSION.getKey();
    private static final String OVERRIDE_KEY = INTERNODE_COMPATIBILITY_MODE_IGNORE_SAI_VERSION_PIN.getKey();

    private InternodeCompatibilityMode modeBefore;
    private File metadataBefore;
    private Path root;

    @BeforeClass
    public static void init()
    {
        SchemaLoader.prepareServer();
    }

    @Before
    public void setUp() throws IOException
    {
        modeBefore = DatabaseDescriptor.getInternodeCompatibilityMode();
        metadataBefore = DatabaseDescriptor.getMetadataDirectory();
        root = Files.createTempDirectory("dse6saipin");
        DatabaseDescriptor.setMetadataDirectory(new File(Files.createDirectories(root.resolve("metadata"))));
        Dse6SaiVersionPin.resetStatus();
    }

    @After
    public void tearDown()
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(modeBefore);
        DatabaseDescriptor.setMetadataDirectory(metadataBefore);
        new File(root).deleteRecursive();
        Dse6SaiVersionPin.resetStatus();
    }

    private static StoredRelease release(String holder, String release)
    {
        return new StoredRelease(holder, new CassandraVersion(release));
    }

    private static List<StoredRelease> releases(StoredRelease... releases)
    {
        return List.of(releases);
    }

    private interface CheckedRunnable
    {
        void run() throws Exception;
    }

    /** Runs {@code action} and returns the messages {@link Dse6SaiVersionPin} logged at {@code level} meanwhile. */
    private static List<String> logsOf(Level level, CheckedRunnable action) throws Exception
    {
        Logger logger = (Logger) LoggerFactory.getLogger(Dse6SaiVersionPin.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try
        {
            action.run();
        }
        finally
        {
            logger.detachAppender(appender);
        }
        return appender.list.stream()
                            .filter(e -> e.getLevel() == level)
                            .map(ILoggingEvent::getFormattedMessage)
                            .collect(Collectors.toList());
    }

    @Test
    public void runsAmongTheDefaultChecksAfterTheNodeMetadataIsLoaded()
    {
        List<StartupCheck> checks = new StartupChecks().withDefaultTests().getPreFlightChecks();
        // checkSystemKeyspaceState initialises the node metadata (and imports DSE's on the first start)
        assertThat(checks.indexOf(StartupChecks.checkDse6SaiVersionPin)).isGreaterThan(checks.indexOf(StartupChecks.checkSystemKeyspaceState));
        assertThat(checks.indexOf(StartupChecks.checkSystemKeyspaceState)).isNotNegative();
    }

    @Test
    public void dseVersionFromTheBuildNumber()
    {
        assertThat(Dse6SaiVersionPin.dseVersion(new CassandraVersion(DSE_68))).isEqualTo(Dse6SaiVersionPin.DseVersion.DSE_6_8);
        assertThat(Dse6SaiVersionPin.dseVersion(new CassandraVersion(DSE_69))).isEqualTo(Dse6SaiVersionPin.DseVersion.DSE_6_9);
        assertThat(Dse6SaiVersionPin.dseVersion(new CassandraVersion("4.0.0.6810"))).isEqualTo(Dse6SaiVersionPin.DseVersion.DSE_6_8);
        assertThat(Dse6SaiVersionPin.dseVersion(new CassandraVersion("4.0.0.685"))).isEqualTo(Dse6SaiVersionPin.DseVersion.DSE_6_8);
        assertThat(Dse6SaiVersionPin.dseVersion(new CassandraVersion("4.0.0.690"))).isEqualTo(Dse6SaiVersionPin.DseVersion.DSE_6_9);
        // 6.0.12, 6.7.8, and builds of no known form
        assertThat(Dse6SaiVersionPin.dseVersion(new CassandraVersion("4.0.0.6012"))).isNull();
        assertThat(Dse6SaiVersionPin.dseVersion(new CassandraVersion("4.0.0.678"))).isNull();
        assertThat(Dse6SaiVersionPin.dseVersion(new CassandraVersion("4.0.0.68"))).isNull();
        assertThat(Dse6SaiVersionPin.dseVersion(new CassandraVersion("4.0.0.68650"))).isNull();
        assertThat(Dse6SaiVersionPin.dseVersion(new CassandraVersion("4.0.0.7065"))).isNull();
    }

    @Test
    public void derivedAaPasses() throws Exception
    {
        try (WithProperties pin = new WithProperties().set(SAI_CURRENT_VERSION, "aa").clear(INTERNODE_COMPATIBILITY_MODE_IGNORE_SAI_VERSION_PIN))
        {
            List<String> info = logsOf(Level.INFO, () -> Dse6SaiVersionPin.verify(releases(release("this node (nodes/local)", DSE_68),
                                                                                           release("peer 127.0.0.2:7000", DSE_68))));
            assertThat(info).containsExactly("DSE 6 compatibility mode: SAI on-disk version pinned to aa (cassandra.sai.latest.version), " +
                                             "derived from DSE 6.8 (release stored for this node (nodes/local) " + DSE_68 +
                                             ", peer 127.0.0.2:7000 " + DSE_68 + ')');
            assertThat(Dse6SaiVersionPin.status()).startsWith("aa (derived from DSE 6.8 (release stored for this node (nodes/local) " + DSE_68);
        }
    }

    @Test
    public void derivedCaPasses() throws Exception
    {
        try (WithProperties pin = new WithProperties().set(SAI_CURRENT_VERSION, "ca").clear(INTERNODE_COMPATIBILITY_MODE_IGNORE_SAI_VERSION_PIN))
        {
            List<String> warnings = logsOf(Level.WARN, () -> Dse6SaiVersionPin.verify(releases(release("peer 127.0.0.2:7000", DSE_69))));
            assertThat(warnings).isEmpty();
            assertThat(Dse6SaiVersionPin.status()).isEqualTo("ca (derived from DSE 6.9 (release stored for peer 127.0.0.2:7000 " + DSE_69 + "))");
        }
    }

    @Test
    public void missingPinIsRefused()
    {
        try (WithProperties pin = new WithProperties().clear(SAI_CURRENT_VERSION).clear(INTERNODE_COMPATIBILITY_MODE_IGNORE_SAI_VERSION_PIN))
        {
            assertThatThrownBy(() -> Dse6SaiVersionPin.verify(releases(release("this node (nodes/local)", DSE_68))))
            .isInstanceOf(StartupException.class)
            .hasMessageStartingWith(Dse6SaiVersionPin.REFUSED + "the SAI on-disk version is not pinned (" + KEY + " is not set, so this node " +
                                    "writes version " + SAI_CURRENT_VERSION.getDefaultValue() + ") but the cluster ran DSE 6.8 (release stored for " +
                                    "this node (nodes/local) " + DSE_68 + "), which writes SAI version aa. Add -D" + KEY + "=aa to " +
                                    "conf/jvm-server.options (or JVM_EXTRA_OPTS) and restart; a node rolled back to DSE must read the SAI index files")
            .hasMessageContaining("-D" + OVERRIDE_KEY + "=true");
            assertThat(Dse6SaiVersionPin.status()).isNull();
        }
    }

    @Test
    public void presenceNotValueCounts()
    {
        // the default value of the property equal to the expected one would not count either: only its presence does
        try (WithProperties pin = new WithProperties().clear(SAI_CURRENT_VERSION).clear(INTERNODE_COMPATIBILITY_MODE_IGNORE_SAI_VERSION_PIN))
        {
            assertThat(SAI_CURRENT_VERSION.isPresent()).isFalse();
            assertThatThrownBy(() -> Dse6SaiVersionPin.verify(releases(release("this node (nodes/local)", DSE_69))))
            .isInstanceOf(StartupException.class)
            .hasMessageContaining("Add -D" + KEY + "=ca to conf/jvm-server.options");
        }
    }

    @Test
    public void wrongPinIsRefused()
    {
        try (WithProperties pin = new WithProperties().set(SAI_CURRENT_VERSION, "ca").clear(INTERNODE_COMPATIBILITY_MODE_IGNORE_SAI_VERSION_PIN))
        {
            assertThatThrownBy(() -> Dse6SaiVersionPin.verify(releases(release("this node (nodes/local)", DSE_68))))
            .isInstanceOf(StartupException.class)
            .hasMessageStartingWith(Dse6SaiVersionPin.REFUSED + KEY + " is ca but the cluster ran DSE 6.8 (release stored for this node " +
                                    "(nodes/local) " + DSE_68 + "), which writes SAI version aa. Set -D" + KEY + "=aa in " +
                                    "conf/jvm-server.options (or JVM_EXTRA_OPTS) and restart; ");
        }
        try (WithProperties pin = new WithProperties().set(SAI_CURRENT_VERSION, "ec").clear(INTERNODE_COMPATIBILITY_MODE_IGNORE_SAI_VERSION_PIN))
        {
            assertThatThrownBy(() -> Dse6SaiVersionPin.verify(releases(release("peer 127.0.0.2:7000", DSE_69))))
            .isInstanceOf(StartupException.class)
            .hasMessageContaining(KEY + " is ec but the cluster ran DSE 6.9")
            .hasMessageContaining("which writes SAI version ca. Set -D" + KEY + "=ca in");
        }
    }

    @Test
    public void disagreeingDseVersionsAreRefused()
    {
        try (WithProperties pin = new WithProperties().set(SAI_CURRENT_VERSION, "aa").clear(INTERNODE_COMPATIBILITY_MODE_IGNORE_SAI_VERSION_PIN))
        {
            assertThatThrownBy(() -> Dse6SaiVersionPin.verify(releases(release("this node (nodes/local)", DSE_68),
                                                                       release("peer 127.0.0.2:7000", DSE_69))))
            .isInstanceOf(StartupException.class)
            .hasMessageStartingWith(Dse6SaiVersionPin.REFUSED + "the DSE releases stored for this node and its saved peers are not all " +
                                    "of one DSE version (DSE 6.8: this node (nodes/local) " + DSE_68 + "; DSE 6.9: peer 127.0.0.2:7000 " +
                                    DSE_69 + "), so the SAI on-disk version to pin cannot be chosen. The upgrade requires one DSE " +
                                    "release across the cluster");
            // a DSE 6 release of no known SAI version next to a known one is a disagreement too
            assertThatThrownBy(() -> Dse6SaiVersionPin.verify(releases(release("this node (nodes/local)", DSE_68),
                                                                       release("peer 127.0.0.3:7000", "4.0.0.6012"))))
            .isInstanceOf(StartupException.class)
            .hasMessageContaining("(DSE 6.8: this node (nodes/local) " + DSE_68 + "; other DSE 6 releases: peer 127.0.0.3:7000 4.0.0.6012)");
        }
    }

    @Test
    public void undeterminableReleaseAcceptsAnExplicitPin() throws Exception
    {
        for (String value : new String[]{ "aa", "ca" })
        {
            try (WithProperties pin = new WithProperties().set(SAI_CURRENT_VERSION, value).clear(INTERNODE_COMPATIBILITY_MODE_IGNORE_SAI_VERSION_PIN))
            {
                List<String> info = logsOf(Level.INFO, () -> Dse6SaiVersionPin.verify(releases()));
                assertThat(info).containsExactly("DSE 6 compatibility mode: SAI on-disk version pinned to " + value + " (cassandra.sai.latest.version), " +
                                                 "set explicitly; the DSE release the cluster ran cannot be determined: no DSE 6 release " +
                                                 "(4.0.0.<build>) is stored for this node or its saved peers");
                assertThat(Dse6SaiVersionPin.status()).startsWith(value + " (set explicitly; ");
            }
        }
        // releases of DSE 6 versions without SAI determine nothing either
        try (WithProperties pin = new WithProperties().set(SAI_CURRENT_VERSION, "aa").clear(INTERNODE_COMPATIBILITY_MODE_IGNORE_SAI_VERSION_PIN))
        {
            List<String> info = logsOf(Level.INFO, () -> Dse6SaiVersionPin.verify(releases(release("peer 127.0.0.3:7000", "4.0.0.678"))));
            assertThat(info).singleElement().asString().endsWith("the DSE 6 releases stored, peer 127.0.0.3:7000 4.0.0.678, are not of DSE 6.8 or 6.9");
        }
    }

    @Test
    public void undeterminableReleaseRefusesAMissingOrOtherPin()
    {
        try (WithProperties pin = new WithProperties().clear(SAI_CURRENT_VERSION).clear(INTERNODE_COMPATIBILITY_MODE_IGNORE_SAI_VERSION_PIN))
        {
            assertThatThrownBy(() -> Dse6SaiVersionPin.verify(releases()))
            .isInstanceOf(StartupException.class)
            .hasMessageStartingWith(Dse6SaiVersionPin.REFUSED + "the SAI on-disk version is not pinned (" + KEY + " is not set, so this node " +
                                    "writes version " + SAI_CURRENT_VERSION.getDefaultValue() + ") and the DSE release the cluster ran cannot " +
                                    "be determined (no DSE 6 release (4.0.0.<build>) is stored for this node or its saved peers). Add -D" + KEY +
                                    "=aa for DSE 6.8 or -D" + KEY + "=ca for DSE 6.9 to conf/jvm-server.options (or JVM_EXTRA_OPTS), matching " +
                                    "the DSE release of the cluster, and restart; a node rolled back to DSE must read");
        }
        try (WithProperties pin = new WithProperties().set(SAI_CURRENT_VERSION, "ba").clear(INTERNODE_COMPATIBILITY_MODE_IGNORE_SAI_VERSION_PIN))
        {
            assertThatThrownBy(() -> Dse6SaiVersionPin.verify(releases()))
            .isInstanceOf(StartupException.class)
            .hasMessageStartingWith(Dse6SaiVersionPin.REFUSED + KEY + " is ba but only aa (DSE 6.8) or ca (DSE 6.9) can be pinned and the DSE " +
                                    "release the cluster ran cannot be determined (")
            .hasMessageContaining("Set -D" + KEY + "=aa for DSE 6.8 or -D" + KEY + "=ca for DSE 6.9 in conf/jvm-server.options");
        }
    }

    @Test
    public void overrideWarnsInsteadOfRefusing() throws Exception
    {
        try (WithProperties pin = new WithProperties().clear(SAI_CURRENT_VERSION).set(INTERNODE_COMPATIBILITY_MODE_IGNORE_SAI_VERSION_PIN, true))
        {
            List<String> warnings = logsOf(Level.WARN, () -> Dse6SaiVersionPin.verify(releases(release("this node (nodes/local)", DSE_68))));
            assertThat(warnings).containsExactly("The SAI on-disk version pin is not enforced (" + OVERRIDE_KEY + "=true): the SAI on-disk " +
                                                 "version is not pinned (" + KEY + " is not set, so this node writes version " +
                                                 SAI_CURRENT_VERSION.getDefaultValue() + ") but the cluster ran DSE 6.8 (release stored for " +
                                                 "this node (nodes/local) " + DSE_68 + "), which writes SAI version aa; this node writes SAI " +
                                                 "version " + SAI_CURRENT_VERSION.getDefaultValue() + ", and a node rolled back to DSE ignores " +
                                                 "the index files of a version it does not know and rebuilds those indexes at startup");
            assertThat(Dse6SaiVersionPin.status()).startsWith("not enforced (" + OVERRIDE_KEY + "=true), this node writes SAI version " +
                                                              SAI_CURRENT_VERSION.getDefaultValue() + ": ");
            // the disagreement and the undeterminable release are not refused either
            assertThat(logsOf(Level.WARN, () -> Dse6SaiVersionPin.verify(releases(release("this node (nodes/local)", DSE_68),
                                                                                release("peer 127.0.0.2:7000", DSE_69)))))
            .singleElement().asString().contains("are not all of one DSE version");
            assertThat(logsOf(Level.WARN, () -> Dse6SaiVersionPin.verify(releases()))).singleElement().asString()
                                                                                     .contains("cannot be determined");
        }
        // with a correct pin the override is still reported
        try (WithProperties pin = new WithProperties().set(SAI_CURRENT_VERSION, "aa").set(INTERNODE_COMPATIBILITY_MODE_IGNORE_SAI_VERSION_PIN, true))
        {
            List<String> warnings = logsOf(Level.WARN, () -> Dse6SaiVersionPin.verify(releases(release("this node (nodes/local)", DSE_68))));
            assertThat(warnings).containsExactly(OVERRIDE_KEY + "=true is set: a missing or wrong SAI on-disk version pin would not refuse " +
                                                 "the start of this node");
            assertThat(Dse6SaiVersionPin.status()).startsWith("aa (derived from DSE 6.8");
        }
    }

    @Test
    public void noneModeChecksNothing() throws Exception
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.NONE);
        DseFixtures.installNodesDirectory(DatabaseDescriptor.getMetadataDirectory().toPath(), DseVersion.DSE_6_8_65, false);
        try (WithProperties pin = new WithProperties().clear(SAI_CURRENT_VERSION).clear(INTERNODE_COMPATIBILITY_MODE_IGNORE_SAI_VERSION_PIN))
        {
            // nodes/local names DSE 6.8 and the property is not set: DSE_6 would refuse; NONE neither refuses nor logs
            Logger logger = (Logger) LoggerFactory.getLogger(Dse6SaiVersionPin.class);
            ListAppender<ILoggingEvent> appender = new ListAppender<>();
            appender.start();
            logger.addAppender(appender);
            try
            {
                StartupChecks.checkDse6SaiVersionPin.execute(OPTIONS);
            }
            finally
            {
                logger.detachAppender(appender);
            }
            assertThat(appender.list).isEmpty();
            assertThat(Dse6SaiVersionPin.status()).isNull();
        }
    }

    @Test
    public void storedReleasesKeepsTheDse6Ones() throws Exception
    {
        PeerInfo dsePeer = new PeerInfo().setPeerAddressAndPort(InetAddressAndPort.getByName("127.0.0.2:7000"));
        dsePeer.setReleaseVersion(new CassandraVersion(DSE_68));
        PeerInfo hcdPeer = new PeerInfo().setPeerAddressAndPort(InetAddressAndPort.getByName("127.0.0.3:7000"));
        hcdPeer.setReleaseVersion(new CassandraVersion("4.0.11.0"));
        PeerInfo upgradedPeer = new PeerInfo().setPeerAddressAndPort(InetAddressAndPort.getByName("127.0.0.4:7000"));
        upgradedPeer.setReleaseVersion(new CassandraVersion("5.0.7.0"));
        PeerInfo noRelease = new PeerInfo().setPeerAddressAndPort(InetAddressAndPort.getByName("127.0.0.5:7000"));

        List<String> found = Dse6SaiVersionPin.storedReleases(new CassandraVersion(DSE_68), new CassandraVersion("5.0.7.0"),
                                                              List.of(dsePeer, hcdPeer, upgradedPeer, noRelease))
                                              .stream().map(StoredRelease::toString).collect(Collectors.toList());
        assertThat(found).containsExactly("this node (nodes/local) " + DSE_68, "peer 127.0.0.2:7000 " + DSE_68);

        // the first start after the import: system.local still holds the imported release, listed once
        found = Dse6SaiVersionPin.storedReleases(new CassandraVersion(DSE_68), new CassandraVersion(DSE_68), List.of())
                                 .stream().map(StoredRelease::toString).collect(Collectors.toList());
        assertThat(found).containsExactly("this node (nodes/local) " + DSE_68);

        // no nodes/local (the in-JVM stand-ins): only system.local counts
        found = Dse6SaiVersionPin.storedReleases(null, new CassandraVersion(DSE_69), List.of())
                                 .stream().map(StoredRelease::toString).collect(Collectors.toList());
        assertThat(found).containsExactly("this node (system.local) " + DSE_69);
        assertThat(Dse6SaiVersionPin.storedReleases(null, null, List.of(hcdPeer))).isEmpty();
    }

    @Test
    public void releaseOfTheDseNodesFiles() throws Exception
    {
        assertThat(CC4UpgradeNodesPersistence.localReleaseVersionInNodesDirectory()).isNull();
        Path metadata = DatabaseDescriptor.getMetadataDirectory().toPath();
        DseFixtures.installNodesDirectory(metadata, DseVersion.DSE_6_8_65, false);
        assertThat(CC4UpgradeNodesPersistence.localReleaseVersionInNodesDirectory()).isEqualTo(new CassandraVersion(DSE_68));
        new File(metadata.resolve("nodes")).deleteRecursive();
        DseFixtures.installNodesDirectory(metadata, DseVersion.DSE_6_9_26, true);
        assertThat(CC4UpgradeNodesPersistence.localReleaseVersionInNodesDirectory()).isEqualTo(new CassandraVersion(DSE_69));
    }

    /** The whole check in DSE_6 mode: the release of DSE's nodes/local and of the saved peers, from the node metadata. */
    @Test
    public void startupCheckDerivesThePinFromTheNodeMetadata() throws Exception
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        Path metadata = DatabaseDescriptor.getMetadataDirectory().toPath();
        try (WithProperties pin = new WithProperties().clear(SAI_CURRENT_VERSION).clear(INTERNODE_COMPATIBILITY_MODE_IGNORE_SAI_VERSION_PIN))
        {
            // no DSE release stored anywhere (this JVM's node runs this software, it has no saved peer)
            assertThatThrownBy(() -> StartupChecks.checkDse6SaiVersionPin.execute(OPTIONS))
            .isInstanceOf(StartupException.class)
            .hasMessageContaining("cannot be determined (no DSE 6 release (4.0.0.<build>) is stored for this node or its saved peers)");

            DseFixtures.installNodesDirectory(metadata, DseVersion.DSE_6_9_26, true);
            assertThatThrownBy(() -> StartupChecks.checkDse6SaiVersionPin.execute(OPTIONS))
            .isInstanceOf(StartupException.class)
            .hasMessageContaining("the cluster ran DSE 6.9 (release stored for this node (nodes/local) " + DSE_69 + ')')
            .hasMessageContaining("Add -D" + KEY + "=ca to conf/jvm-server.options");
        }
        try (WithProperties pin = new WithProperties().set(SAI_CURRENT_VERSION, "ca").clear(INTERNODE_COMPATIBILITY_MODE_IGNORE_SAI_VERSION_PIN))
        {
            StartupChecks.checkDse6SaiVersionPin.execute(OPTIONS);
            assertThat(Dse6SaiVersionPin.status()).isEqualTo("ca (derived from DSE 6.9 (release stored for this node (nodes/local) " + DSE_69 + "))");

            // a saved peer stored with a DSE 6.8 release disagrees with the node's own 6.9
            InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.62:7000");
            Nodes.peers().update(peer, p -> p.setReleaseVersion(new CassandraVersion(DSE_68)), true);
            try
            {
                assertThatThrownBy(() -> StartupChecks.checkDse6SaiVersionPin.execute(OPTIONS))
                .isInstanceOf(StartupException.class)
                .hasMessageContaining("(DSE 6.8: peer 127.0.0.62:7000 " + DSE_68 + "; DSE 6.9: this node (nodes/local) " + DSE_69 + ')');
            }
            finally
            {
                Nodes.peers().remove(peer, true, true);
            }
        }
    }
}
