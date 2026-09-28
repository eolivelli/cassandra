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

package org.apache.cassandra.hints;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.google.common.collect.ImmutableMap;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.InternodeCompatibilityMode;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileInputStreamPlus;
import org.apache.cassandra.utils.Clock;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What this software does with a hints file left behind by DataStax Enterprise 6 on a node upgraded in
 * place: nothing. DSE names its files {@code <host id>-<timestamp>-v<version>.hints}, which the hints
 * catalog's file-name filter does not match, so the file is never opened, never delivered and never moved
 * aside as corrupt, in either mode. Its descriptor has the 3.0 layout but DSE's own version (-1), which this
 * software does not know. In {@code internode_compatibility_mode: DSE_6} the catalog lists such files in one
 * warning when it loads; with {@code NONE} it is silent.
 */
public class DseHintsFileTest
{
    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    @BeforeClass
    public static void initialize()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void dseHintsFileIsNeitherLoadedNorTouchedWithNone() throws IOException
    {
        assertDseFileUntouched(InternodeCompatibilityMode.NONE, DseVersion.DSE_6_8_65);
    }

    @Test
    public void dseHintsFileIsNeitherLoadedNorTouchedInDse6Mode() throws IOException
    {
        assertDseFileUntouched(InternodeCompatibilityMode.DSE_6, DseVersion.DSE_6_8_65);
    }

    @Test
    public void dse6926HintsFileIsNeitherLoadedNorTouchedWithNone() throws IOException
    {
        assertDseFileUntouched(InternodeCompatibilityMode.NONE, DseVersion.DSE_6_9_26);
    }

    @Test
    public void dse6926HintsFileIsNeitherLoadedNorTouchedInDse6Mode() throws IOException
    {
        assertDseFileUntouched(InternodeCompatibilityMode.DSE_6, DseVersion.DSE_6_9_26);
    }

    @Test
    public void dseHintsDescriptorOf6865IsDsesOwn() throws IOException
    {
        assertDescriptorIsDsesOwn(DseVersion.DSE_6_8_65);
    }

    @Test
    public void dseHintsDescriptorOf6926IsDsesOwn() throws IOException
    {
        assertDescriptorIsDsesOwn(DseVersion.DSE_6_9_26);
    }

    @Test
    public void dse6ModeWarnsOnceListingTheDseHintsFiles() throws IOException
    {
        File directory = new File(folder.newFolder());
        Path dseFile = install(directory, DseVersion.DSE_6_8_65);
        Path second = install(directory, DseVersion.DSE_6_9_26);

        List<String> warnings = loadAndCollectWarnings(directory, InternodeCompatibilityMode.DSE_6, 0);
        assertThat(warnings).hasSize(1);
        assertThat(warnings.get(0)).startsWith("2 hints file(s) written by DataStax Enterprise 6")
                                   .contains(dseFile.toString())
                                   .contains(second.toString())
                                   .contains("left in place unread")
                                   .contains("rolled back to DSE")
                                   .contains("run a repair");
    }

    @Test
    public void dse6ModeNamesAtMostTheFirstHundredDseHintsFiles() throws IOException
    {
        File directory = new File(folder.newFolder());
        List<String> names = new ArrayList<>();
        for (int i = 0; i <= HintsCatalog.MAX_DSE_HINTS_FILES_IN_WARNING; i++)
        {
            // only the names matter: the catalog never opens these files
            String name = new UUID(0, i) + "-1790335633208-v1.hints";
            Files.createFile(directory.toPath().resolve(name));
            names.add(name);
        }
        Collections.sort(names);

        List<ILoggingEvent> events = loadAndCollectEvents(directory, InternodeCompatibilityMode.DSE_6, 0);
        List<String> warnings = messages(events, Level.WARN);
        assertThat(warnings).hasSize(1);
        assertThat(warnings.get(0)).startsWith((HintsCatalog.MAX_DSE_HINTS_FILES_IN_WARNING + 1) + " hints file(s) written by DataStax Enterprise 6")
                                   .contains(names.get(HintsCatalog.MAX_DSE_HINTS_FILES_IN_WARNING - 1))
                                   .doesNotContain(names.get(HintsCatalog.MAX_DSE_HINTS_FILES_IN_WARNING))
                                   .contains(" and 1 more (all listed at DEBUG)");
        List<String> debug = messages(events, Level.DEBUG).stream()
                                                          .filter(m -> m.startsWith("Hints files written by DataStax Enterprise 6"))
                                                          .collect(Collectors.toList());
        assertThat(debug).hasSize(1);
        assertThat(debug.get(0)).contains(names.get(0)).contains(names.get(HintsCatalog.MAX_DSE_HINTS_FILES_IN_WARNING));
    }

    @Test
    public void aListingFailureIsLoggedAndNotFatal() throws IOException
    {
        // a regular file where the directory should be: listing it fails with an IOException
        File notADirectory = new File(folder.newFile());
        assertListingFailureLogged(notADirectory, HintsCatalog::dseHintsFiles);
    }

    @Test
    public void aFailureWhileIteratingTheListingIsLoggedAndNotFatal() throws IOException
    {
        // Files.list reports an I/O error met while iterating the directory as an UncheckedIOException
        File directory = new File(folder.newFolder());
        assertListingFailureLogged(directory, dir -> { throw new UncheckedIOException(new IOException("read error")); });
    }

    private static void assertListingFailureLogged(File directory, HintsCatalog.DseHintsFileLister lister)
    {
        Logger logger = (Logger) LoggerFactory.getLogger(HintsCatalog.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try
        {
            assertThat(HintsCatalog.warnAboutDseHintsFiles(directory, lister)).isEqualTo(-1);
            assertThat(appender.list).extracting(ILoggingEvent::getFormattedMessage)
                                     .containsExactly("Unable to look for hints files written by DataStax Enterprise 6 in " + directory);
        }
        finally
        {
            logger.detachAppender(appender);
            appender.stop();
        }
    }

    @Test
    public void noneModeIsSilent() throws IOException
    {
        File directory = new File(folder.newFolder());
        install(directory, DseVersion.DSE_6_8_65);
        install(directory, DseVersion.DSE_6_9_26);

        assertThat(loadAndCollectWarnings(directory, InternodeCompatibilityMode.NONE, 0)).isEmpty();
    }

    @Test
    public void dse6ModeIgnoresDseCompanionFilesAndLoadsItsOwnHints() throws IOException
    {
        File directory = new File(folder.newFolder());
        // DSE's companion files of a hints file (A06.06) are not hints files
        String dseBase = UUID.randomUUID() + "-1790335633208-v1";
        Files.createFile(directory.toPath().resolve(dseBase + "-Statistics.hints"));
        Files.createFile(directory.toPath().resolve(dseBase + ".crc32"));
        // a hints file of this software, version 2 as written with storage_compatibility_mode HCD_1
        HintsDescriptor own = new HintsDescriptor(UUID.randomUUID(), HintsDescriptor.VERSION_40, Clock.Global.currentTimeMillis(), ImmutableMap.of());
        HintsWriter.create(directory, own).close();

        assertThat(loadAndCollectWarnings(directory, InternodeCompatibilityMode.DSE_6, 1)).isEmpty();
    }

    private void assertDseFileUntouched(InternodeCompatibilityMode mode, DseVersion version) throws IOException
    {
        File directory = new File(folder.newFolder());
        Path dseFile = install(directory, version);
        byte[] before = Files.readAllBytes(dseFile);

        assertThat(HintsDescriptor.isHintFileName(dseFile)).isFalse();
        assertThat(HintsCatalog.dseHintsFiles(directory)).containsExactly(dseFile);

        loadAndCollectWarnings(directory, mode, 0);

        assertThat(Files.readAllBytes(dseFile)).isEqualTo(before);
        assertThat(list(directory)).containsExactly(dseFile.getFileName().toString());
    }

    private static void assertDescriptorIsDsesOwn(DseVersion version) throws IOException
    {
        Path dseFile = DseFixtures.hintsFile(version);
        // <host id>-<timestamp>-v1.hints
        String[] parts = dseFile.getFileName().toString().split("-");
        UUID hostId = UUID.fromString(String.join("-", parts[0], parts[1], parts[2], parts[3], parts[4]));
        long timestamp = Long.parseLong(parts[5]);

        HintsDescriptor descriptor;
        try (FileInputStreamPlus in = new FileInputStreamPlus(dseFile))
        {
            descriptor = HintsDescriptor.deserialize(in);
        }
        // the header layout is the 3.0 one (version, timestamp, host id, parameters, checksums), but DSE writes -1
        // as the version, which maps to no messaging version here
        assertThat(descriptor.hostId).isEqualTo(hostId);
        assertThat(descriptor.timestamp).isEqualTo(timestamp);
        assertThat(descriptor.version).isEqualTo(-1);
        assertThat(descriptor.parameters).isEmpty();
        assertThatThrownBy(descriptor::messagingVersion).isInstanceOf(AssertionError.class);
    }

    private static Path install(File directory, DseVersion version) throws IOException
    {
        Path source = DseFixtures.hintsFile(version);
        return Files.copy(source, directory.toPath().resolve(source.getFileName().toString()));
    }

    private static List<String> list(File directory) throws IOException
    {
        try (Stream<Path> files = Files.list(directory.toPath()))
        {
            return files.map(p -> p.getFileName().toString()).collect(Collectors.toList());
        }
    }

    /** Loads the catalog in the given mode, asserts the number of stores it found, returns its WARN messages. */
    private static List<String> loadAndCollectWarnings(File directory, InternodeCompatibilityMode mode, int expectedStores)
    {
        return messages(loadAndCollectEvents(directory, mode, expectedStores), Level.WARN);
    }

    private static List<String> messages(List<ILoggingEvent> events, Level level)
    {
        return events.stream()
                     .filter(event -> event.getLevel() == level)
                     .map(ILoggingEvent::getFormattedMessage)
                     .collect(Collectors.toList());
    }

    /** Loads the catalog in the given mode, asserts the number of stores it found, returns what it logged, DEBUG included. */
    private static List<ILoggingEvent> loadAndCollectEvents(File directory, InternodeCompatibilityMode mode, int expectedStores)
    {
        Logger logger = (Logger) LoggerFactory.getLogger(HintsCatalog.class);
        Level previousLevel = logger.getLevel();
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        logger.setLevel(Level.DEBUG);
        InternodeCompatibilityMode previous = DatabaseDescriptor.getInternodeCompatibilityMode();
        try
        {
            DatabaseDescriptor.setInternodeCompatibilityMode(mode);
            HintsCatalog catalog = HintsCatalog.load(directory, ImmutableMap.of());
            assertThat(catalog.stores().count()).isEqualTo(expectedStores);
            assertThat(catalog.hasFiles()).isEqualTo(expectedStores > 0);
            return new ArrayList<>(appender.list);
        }
        finally
        {
            DatabaseDescriptor.setInternodeCompatibilityMode(previous);
            logger.setLevel(previousLevel);
            logger.detachAppender(appender);
            appender.stop();
        }
    }
}
