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
import java.nio.ByteBuffer;
import java.nio.file.DirectoryIteratorException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileSystemException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.zip.CRC32;

import com.google.common.collect.ImmutableMap;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

import org.apache.cassandra.auth.AuthKeyspace;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.InternodeCompatibilityMode;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.exceptions.UnrecoverableIllegalStateException;
import org.apache.cassandra.io.FSError;
import org.apache.cassandra.io.FSErrorHandler;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileInputStreamPlus;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.metrics.HintsServiceMetrics;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaTestUtil;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.INativeLibrary;
import org.apache.cassandra.utils.JVMKiller;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.KillerForTests;
import org.apache.cassandra.utils.vint.VIntCoding;

import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The conversion of the hints files DataStax Enterprise 6 left on a node upgraded in place into hints files of this
 * software ({@link DseHintsConverter}), on the 6.8.65 and 6.9.26 fixtures: which hints are converted, which are
 * dropped and why, what the new file holds, when the DSE file and its companions are deleted, and that a failure
 * keeps them and does not throw. With {@code internode_compatibility_mode: NONE} nothing is converted. The time the
 * TTL of the hints is checked against is set by each test, close after the last hint of the fixture.
 */
public class DseHintsConversionTest extends CQLTester
{
    private static final String FIXTURE_KEYSPACE = DseFixtures.FIXTURE_KEYSPACE;
    private static final TableId ROLE_PERMISSIONS = TableId.fromUUID(DseFixtures.ROLE_PERMISSIONS_TABLE_ID);
    private static final TableId NODESYNC_STATUS = TableId.fromUUID(DseFixtures.NODESYNC_STATUS_TABLE_ID);
    /** DSE's hints file header: version, timestamp, host id, parameters length, CRC32, {@code {}}, CRC32. */
    private static final int HEADER_SIZE = 4 + 8 + 16 + 4 + 4 + 2 + 4;

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private File directory;
    private final List<HintsDescriptor> handedOver = new ArrayList<>();
    private Logger converterLogger;
    private ListAppender<ILoggingEvent> appender;

    /** {@code system_auth}, whose {@code role_permissions} DSE hints with the fixture tables. */
    @BeforeClass
    public static void createAuthKeyspace()
    {
        SchemaTestUtil.addOrUpdateKeyspace(AuthKeyspace.metadata(), true);
    }

    @Before
    public void setUpDirectoryAndLog() throws IOException
    {
        directory = new File(folder.newFolder());
        converterLogger = (Logger) LoggerFactory.getLogger(DseHintsConverter.class);
        appender = new ListAppender<>();
        appender.start();
        converterLogger.addAppender(appender);
    }

    @After
    public void tearDownLogAndKeyspace() throws Throwable
    {
        converterLogger.detachAppender(appender);
        appender.stop();
        execute("DROP KEYSPACE IF EXISTS " + FIXTURE_KEYSPACE);
    }

    @Test
    public void theHintsOf6865AreConvertedAndTheDseFilesDeleted() throws Throwable
    {
        assertConvertedAndDeleted(DseVersion.DSE_6_8_65);
    }

    @Test
    public void theHintsOf6926AreConvertedAndTheDseFilesDeleted() throws Throwable
    {
        assertConvertedAndDeleted(DseVersion.DSE_6_9_26);
    }

    @Test
    public void theHintsOf6865ForAHostNotInTheRingAreDropped() throws Throwable
    {
        assertDroppedForAHostNotInTheRing(DseVersion.DSE_6_8_65);
    }

    @Test
    public void theHintsOf6926ForAHostNotInTheRingAreDropped() throws Throwable
    {
        assertDroppedForAHostNotInTheRing(DseVersion.DSE_6_9_26);
    }

    @Test
    public void theExpiredHintsOf6865AreDropped() throws Throwable
    {
        assertExpiredDropped(DseVersion.DSE_6_8_65);
    }

    @Test
    public void theExpiredHintsOf6926AreDropped() throws Throwable
    {
        assertExpiredDropped(DseVersion.DSE_6_9_26);
    }

    @Test
    public void aCorruptHintOf6865KeepsTheDseFiles() throws Throwable
    {
        assertCorruptLastHintKeepsTheFiles(DseVersion.DSE_6_8_65);
    }

    @Test
    public void aCorruptHintOf6926KeepsTheDseFiles() throws Throwable
    {
        assertCorruptLastHintKeepsTheFiles(DseVersion.DSE_6_9_26);
    }

    @Test
    public void aCutFileKeepsTheDseFiles() throws Throwable
    {
        createFixtureSchema(DseVersion.DSE_6_8_65);
        Path dseFile = install(DseVersion.DSE_6_8_65);
        byte[] bytes = Files.readAllBytes(dseFile);
        byte[] cut = new byte[bytes.length - 3];
        System.arraycopy(bytes, 0, cut, 0, cut.length);
        Files.write(dseFile, cut);
        List<String> before = list();

        assertThat(converter(id -> true).convert(dseFile, now(DseVersion.DSE_6_8_65))).isNull();

        assertThat(list()).containsExactlyInAnyOrderElementsOf(before);
        assertThat(Files.readAllBytes(dseFile)).isEqualTo(cut);
        assertThat(handedOver).isEmpty();
        assertThat(warnings()).singleElement().asString().contains("is cut in its hint");
    }

    /** The DSE file is the commit point: a companion that cannot be deleted afterwards is only logged. */
    @Test
    public void aCompanionThatCannotBeDeletedIsLoggedAndTheConversionStands() throws Throwable
    {
        createFixtureSchema(DseVersion.DSE_6_8_65);
        Path dseFile = install(DseVersion.DSE_6_8_65);
        // a companion that cannot be deleted: a directory that is not empty
        Path crc = companion(dseFile, ".crc32");
        Files.delete(crc);
        Files.createDirectories(crc.resolve("blocker"));

        DseHintsConverter.Counts counts = converter(id -> true).convert(dseFile, now(DseVersion.DSE_6_8_65));

        assertThat(counts).isNotNull();
        assertThat(counts.converted).isPositive();
        assertThat(dseFile).doesNotExist();
        assertThat(companion(dseFile, "-Statistics.hints")).doesNotExist();
        assertThat(crc).isDirectory();
        assertThat(handedOver).hasSize(1);
        List<String> expectedFiles = expectedNewFiles();
        expectedFiles.add(crc.getFileName().toString());
        assertThat(list()).containsExactlyInAnyOrderElementsOf(expectedFiles);
        assertThat(warnings()).singleElement().asString()
                              .startsWith("DSE 6 compatibility mode: unable to delete " + crc + ", a companion file of the DataStax Enterprise 6 hints file " + dseFile.getFileName())
                              .contains("DirectoryNotEmptyException")
                              .endsWith("Delete it by hand; it holds no hint.");
        assertThat(messages(Level.INFO)).singleElement().asString().endsWith("expired); deleted it");
    }

    /**
     * A disk error while converting (here from the ring check, before any hint is written) keeps the DSE files, is
     * logged and reaches neither the disk failure handler nor the JVM killer of {@code disk_failure_policy: die}, which
     * would stop the starting node; the controls show both are live.
     */
    @Test
    public void aDiskErrorKeepsTheDseFilesAndSparesTheDiskFailurePolicy() throws Throwable
    {
        createFixtureSchema(DseVersion.DSE_6_8_65);
        Path dseFile = install(DseVersion.DSE_6_8_65);
        List<String> before = list();
        Predicate<UUID> failing = id -> { throw new FSReadError(new IOException("disk read error"), dseFile.toString()); };

        List<Throwable> handled = new ArrayList<>();
        KillerForTests killer = withDiskFailurePolicyDie(handled, () -> {
            assertThat(converter(failing).convert(dseFile, now(DseVersion.DSE_6_8_65))).isNull();
            assertThat(handled).as("disk failure handler calls").isEmpty();
        });
        assertThat(killer.wasKilled()).as("killed by the conversion").isFalse();

        // controls: the same disk error, inspected, reaches both
        KillerForTests control = withDiskFailurePolicyDie(handled, () -> JVMStabilityInspector.inspectThrowable(new FSReadError(new IOException("control"), dseFile.toString())));
        assertThat(handled).hasSize(1);
        assertThat(control.wasKilled()).isTrue();

        assertThat(list()).containsExactlyInAnyOrderElementsOf(before);
        assertThat(handedOver).isEmpty();
        assertThat(warnings()).singleElement().asString()
                              .contains("unable to convert the hints file " + dseFile.getFileName() + " written by DataStax Enterprise 6")
                              .contains("disk read error")
                              .contains("left in place with its companion files");
    }

    /** Disk errors only are spared: an error the stability inspector deems fatal still reaches it. */
    @Test
    public void anUnrecoverableErrorIsStillInspected() throws Throwable
    {
        Path dseFile = install(DseVersion.DSE_6_8_65);
        List<String> before = list();
        Predicate<UUID> failing = id -> { throw new UnrecoverableIllegalStateException("unrecoverable"); };

        KillerForTests killer = withDiskFailurePolicyDie(new ArrayList<>(), () -> assertThat(converter(failing).convert(dseFile, now(DseVersion.DSE_6_8_65))).isNull());

        assertThat(killer.wasKilled()).isTrue();
        assertThat(list()).containsExactlyInAnyOrderElementsOf(before);
        assertThat(warnings()).singleElement().asString().contains("unable to convert the hints file").contains("unrecoverable");
    }

    /** An unrecoverable state is inspected even when a disk error comes with it. */
    @Test
    public void anUnrecoverableErrorWithADiskErrorIsStillInspected() throws Throwable
    {
        Path dseFile = install(DseVersion.DSE_6_8_65);
        Predicate<UUID> failing = id -> {
            UnrecoverableIllegalStateException e = new UnrecoverableIllegalStateException("unrecoverable");
            e.addSuppressed(new FSReadError(new IOException("disk error"), dseFile.toString()));
            throw e;
        };

        List<String> before = list();
        // best_effort: a disk error alone would not kill, only the unrecoverable state can
        KillerForTests killer = withDiskFailurePolicy(Config.DiskFailurePolicy.best_effort, new ArrayList<>(),
                                                      () -> assertThat(converter(failing).convert(dseFile, now(DseVersion.DSE_6_8_65))).isNull());

        assertThat(killer.wasKilled()).isTrue();
        assertThat(list()).containsExactlyInAnyOrderElementsOf(before);
        assertThat(warnings()).singleElement().asString()
                              .contains("UnrecoverableIllegalStateException: unrecoverable, suppressed: [FSReadError in ")
                              .contains(", caused by java.io.IOException: disk error]");
    }

    /** An exhaustion of file handles inside a disk error is fatal to the stability inspector: it is inspected alone. */
    @Test
    public void fileHandleExhaustionInsideADiskErrorIsInspected() throws Throwable
    {
        Path dseFile = install(DseVersion.DSE_6_8_65);
        List<String> before = list();
        Predicate<UUID> failing = id -> { throw new FSWriteError(new FileSystemException(dseFile.toString(), null, "Too many open files"), dseFile.toString()); };
        List<Throwable> handled = new ArrayList<>();

        KillerForTests killer = withDiskFailurePolicy(Config.DiskFailurePolicy.best_effort, handled,
                                                      () -> assertThat(converter(failing).convert(dseFile, now(DseVersion.DSE_6_8_65))).isNull());

        assertThat(killer.wasKilled()).isTrue();
        assertThat(handled).isEmpty();
        assertThat(list()).containsExactlyInAnyOrderElementsOf(before);
        assertThat(warnings()).singleElement().asString().contains("Too many open files");

        // control: the same disk error with an ordinary message is spared
        Predicate<UUID> ordinary = id -> { throw new FSWriteError(new FileSystemException(dseFile.toString(), null, "Input/output error"), dseFile.toString()); };
        KillerForTests control = withDiskFailurePolicy(Config.DiskFailurePolicy.best_effort, handled,
                                                       () -> assertThat(converter(ordinary).convert(dseFile, now(DseVersion.DSE_6_8_65))).isNull());
        assertThat(control.wasKilled()).isFalse();
        assertThat(handled).isEmpty();
    }

    /** A disk error hidden as the cause of another failure is spared too. */
    @Test
    public void aDiskErrorAmongTheCausesIsSpared() throws Throwable
    {
        assertHiddenDiskErrorSpared(dseFile -> new RuntimeException(new FSReadError(new IOException("hidden disk error"), dseFile.toString())));
    }

    /** And as a suppressed exception. */
    @Test
    public void aSuppressedDiskErrorIsSpared() throws Throwable
    {
        assertHiddenDiskErrorSpared(dseFile -> {
            RuntimeException e = new RuntimeException("wrapper");
            e.addSuppressed(new FSWriteError(new IOException("hidden disk error"), dseFile.toString()));
            return e;
        });
    }

    private void assertHiddenDiskErrorSpared(Function<Path, RuntimeException> failure) throws Throwable
    {
        Path dseFile = install(DseVersion.DSE_6_8_65);
        List<String> before = list();
        Predicate<UUID> failing = id -> { throw failure.apply(dseFile); };
        List<Throwable> handled = new ArrayList<>();

        KillerForTests killer = withDiskFailurePolicyDie(handled, () -> assertThat(converter(failing).convert(dseFile, now(DseVersion.DSE_6_8_65))).isNull());

        assertThat(killer.wasKilled()).isFalse();
        assertThat(handled).isEmpty();
        assertThat(list()).containsExactlyInAnyOrderElementsOf(before);
        assertThat(warnings()).singleElement().asString().contains("unable to convert the hints file").contains("hidden disk error");
    }

    /**
     * HintsWriter opened the new file, then failed writing its descriptor: the file is this run's and is deleted, the
     * hints-on-disk count is untouched, the DSE files stay.
     */
    @Test
    public void aNewFileOpenedThenFailingIsDeleted() throws Throwable
    {
        createFixtureSchema(DseVersion.DSE_6_8_65);
        Path dseFile = install(DseVersion.DSE_6_8_65);
        List<String> before = list();
        long onDisk = HintsServiceMetrics.hintsOnDisk.getCount();
        List<String> opened = new ArrayList<>();
        DseHintsConverter converter = new DseHintsConverter(directory, ImmutableMap.of(), id -> true, id -> null, handedOver::add, (dir, descriptor) -> {
            Files.createFile(descriptor.file(dir).toPath());
            opened.add(descriptor.fileName());
            throw new IOException("descriptor write failed");
        }, Files::delete);

        assertThat(converter.convert(dseFile, now(DseVersion.DSE_6_8_65))).isNull();

        assertThat(opened).hasSize(1);
        assertThat(list()).containsExactlyInAnyOrderElementsOf(before);
        assertThat(HintsServiceMetrics.hintsOnDisk.getCount()).isEqualTo(onDisk);
        assertThat(warnings()).singleElement().asString().contains("descriptor write failed");
    }

    /** The name was taken between the check and the opening: that file is not this run's and is left alone. */
    @Test
    public void aNameTakenAtTheOpeningIsLeftAlone() throws Throwable
    {
        createFixtureSchema(DseVersion.DSE_6_8_65);
        Path dseFile = install(DseVersion.DSE_6_8_65);
        List<String> before = list();
        List<Path> taken = new ArrayList<>();
        DseHintsConverter converter = new DseHintsConverter(directory, ImmutableMap.of(), id -> true, id -> null, handedOver::add, (dir, descriptor) -> {
            Path file = descriptor.file(dir).toPath();
            Files.write(file, new byte[]{ 1, 2, 3 });
            taken.add(file);
            throw new FileAlreadyExistsException(file.toString());
        }, Files::delete);

        assertThat(converter.convert(dseFile, now(DseVersion.DSE_6_8_65))).isNull();

        assertThat(taken).singleElement().satisfies(file -> assertThat(Files.readAllBytes(file)).containsExactly(1, 2, 3));
        List<String> expectedFiles = new ArrayList<>(before);
        expectedFiles.add(taken.get(0).getFileName().toString());
        assertThat(list()).containsExactlyInAnyOrderElementsOf(expectedFiles);
        assertThat(warnings()).singleElement().asString().contains("FileAlreadyExistsException");
    }

    /**
     * The DSE file cannot be deleted at the commit point: the new file, complete and counted on disk, is deleted with
     * its companions and uncounted, the DSE file and its companions stay. A disk error there is spared as well.
     */
    @Test
    public void aFailureToDeleteTheDseFileDeletesTheNewOne() throws Throwable
    {
        assertDseFileDeletionFailure(new IOException("busy"));
    }

    @Test
    public void aDiskErrorDeletingTheDseFileDeletesTheNewOne() throws Throwable
    {
        assertDseFileDeletionFailure(new FSWriteError(new IOException("read-only file system"), "the DSE file"));
    }

    private void assertDseFileDeletionFailure(Throwable failure) throws Throwable
    {
        createFixtureSchema(DseVersion.DSE_6_8_65);
        Path dseFile = install(DseVersion.DSE_6_8_65);
        List<String> before = list();
        long onDisk = HintsServiceMetrics.hintsOnDisk.getCount();
        long[] onDiskAtTheCommitPoint = new long[1];
        List<String> atTheCommitPoint = new ArrayList<>();
        DseHintsConverter converter = new DseHintsConverter(directory, ImmutableMap.of(), id -> true, id -> null, handedOver::add, HintsWriter::create, file -> {
            onDiskAtTheCommitPoint[0] = HintsServiceMetrics.hintsOnDisk.getCount();
            atTheCommitPoint.addAll(list());
            if (failure instanceof IOException)
                throw (IOException) failure;
            throw (Error) failure;
        });
        Expected expected = expected(DseVersion.DSE_6_8_65, TableId.fromUUID(DseFixtures.fixtureTableId(DseVersion.DSE_6_8_65)));

        KillerForTests killer = withDiskFailurePolicyDie(new ArrayList<>(), () -> assertThat(converter.convert(dseFile, now(DseVersion.DSE_6_8_65))).isNull());

        assertThat(killer.wasKilled()).isFalse();
        assertThat(onDiskAtTheCommitPoint[0] - onDisk).as("hints counted on disk at the commit point").isEqualTo(expected.converted);
        assertThat(atTheCommitPoint).hasSize(before.size() + 3); // the new file and its two companions
        assertThat(HintsServiceMetrics.hintsOnDisk.getCount()).isEqualTo(onDisk);
        assertThat(list()).containsExactlyInAnyOrderElementsOf(before);
        assertThat(handedOver).isEmpty();
        assertThat(warnings()).singleElement().asString()
                              .contains("unable to convert the hints file " + dseFile.getFileName())
                              .contains(failure.getClass().getSimpleName());
    }

    /** The guard of the dispatch start: a failure outside the conversion of a file is logged and goes no further. */
    @Test
    public void aFailureOutsideTheFilesIsLoggedAndNeverStopsTheStart()
    {
        DseHintsConverter converter = converter(id -> true);
        DseHintsConverter.convertAtDispatchStart(() -> converter.convertAll(dir -> { throw new DirectoryIteratorException(new IOException("listing broke")); }, 0));

        assertThat(warnings()).singleElement().asString()
                              .startsWith("DSE 6 compatibility mode: the conversion of the hints files written by DataStax Enterprise 6 failed: " +
                                          "java.nio.file.DirectoryIteratorException")
                              .contains("listing broke")
                              .endsWith("The files not converted yet are left in place and converted at the next start of this node.");
    }

    /** The DSE file disappeared before the commit point: the new file holds its hints and is handed over. */
    @Test
    public void aDseFileGoneAtTheCommitPointKeepsTheNewFile() throws Throwable
    {
        createFixtureSchema(DseVersion.DSE_6_9_26);
        Path dseFile = install(DseVersion.DSE_6_9_26);
        DseHintsConverter converter = new DseHintsConverter(directory, ImmutableMap.of(), id -> true, id -> null, handedOver::add, HintsWriter::create, file -> {
            Files.delete(file);
            throw new NoSuchFileException(file.toString());
        });

        assertThat(converter.convert(dseFile, now(DseVersion.DSE_6_9_26))).isNotNull();

        assertThat(dseFile).doesNotExist();
        assertThat(handedOver).hasSize(1);
        assertThat(list()).containsExactlyInAnyOrderElementsOf(expectedNewFiles());
        assertThat(warnings()).singleElement().asString()
                              .isEqualTo("DSE 6 compatibility mode: the hints file " + dseFile.getFileName() + " written by DataStax Enterprise 6 " +
                                         "disappeared while it was converted; its hints are kept in " + handedOver.get(0).fileName());
        assertThat(messages(Level.INFO)).singleElement().asString().endsWith("expired); found it gone and its companion files");
    }

    /** Same with nothing to convert: no new file, the WARN says so. */
    @Test
    public void aDseFileWithNothingToConvertGoneAtTheCommitPoint() throws Throwable
    {
        Path dseFile = install(DseVersion.DSE_6_9_26);
        DseHintsConverter converter = new DseHintsConverter(directory, ImmutableMap.of(), id -> false, id -> null, handedOver::add, HintsWriter::create, file -> {
            Files.delete(file);
            throw new NoSuchFileException(file.toString());
        });

        assertThat(converter.convert(dseFile, now(DseVersion.DSE_6_9_26))).isNotNull();

        assertThat(handedOver).isEmpty();
        assertThat(list()).isEmpty();
        assertThat(warnings()).singleElement().asString()
                              .isEqualTo("DSE 6 compatibility mode: the hints file " + dseFile.getFileName() + " written by DataStax Enterprise 6 " +
                                         "disappeared while it was converted; it had no hint to keep");
        assertThat(messages(Level.INFO)).singleElement().asString()
                                        .contains("0 hint(s) written to no file")
                                        .endsWith("expired); found it gone and its companion files");
    }

    /** A failing endpoint provider, used only for the log line, does not undo the conversion. */
    @Test
    public void aFailingEndpointLookupLeavesTheConversionStanding() throws Throwable
    {
        assertEndpointFailureHarmless(new IllegalStateException("custom provider broke"));
    }

    @Test
    public void anAssertingEndpointLookupLeavesTheConversionStanding() throws Throwable
    {
        assertEndpointFailureHarmless(new AssertionError("custom provider broke"));
    }

    private void assertEndpointFailureHarmless(Throwable failure) throws Throwable
    {
        createFixtureSchema(DseVersion.DSE_6_9_26);
        Path dseFile = install(DseVersion.DSE_6_9_26);
        DseHintsConverter converter = new DseHintsConverter(directory, ImmutableMap.of(), id -> true, id -> {
            if (failure instanceof Error)
                throw (Error) failure;
            throw (RuntimeException) failure;
        }, handedOver::add);

        assertThat(converter.convert(dseFile, now(DseVersion.DSE_6_9_26))).isNotNull();

        assertThat(dseFile).doesNotExist();
        assertThat(handedOver).hasSize(1);
        assertThat(warnings()).isEmpty();
        assertThat(messages(Level.INFO)).singleElement().asString()
                                        .contains("(address unknown: " + failure + ')');
    }

    /**
     * Closing the writing session fails (its flush): only the channel is closed, no checksum or statistics file is
     * written, the new file is deleted and was never counted on disk, the DSE files stay.
     */
    @Test
    public void aFailureClosingTheSessionLeavesNothingBehind() throws Throwable
    {
        createFixtureSchema(DseVersion.DSE_6_8_65);
        Path dseFile = install(DseVersion.DSE_6_8_65);
        List<String> before = list();
        long onDisk = HintsServiceMetrics.hintsOnDisk.getCount();
        DseHintsConverter converter = new DseHintsConverter(directory, ImmutableMap.of(), id -> true, id -> null, handedOver::add, (dir, descriptor) -> {
            HintsWriter real = HintsWriter.create(dir, descriptor);
            return new HintsWriter(dir, descriptor, real.getFile(), real.channel, INativeLibrary.instance.getfd(real.channel), real.globalCRC)
            {
                @Override
                protected void writeBuffer(ByteBuffer bb) throws IOException
                {
                    throw new IOException("flush failed");
                }
            };
        }, Files::delete);

        assertThat(converter.convert(dseFile, now(DseVersion.DSE_6_8_65))).isNull();

        assertThat(list()).containsExactlyInAnyOrderElementsOf(before);
        assertThat(HintsServiceMetrics.hintsOnDisk.getCount()).isEqualTo(onDisk);
        assertThat(handedOver).isEmpty();
        assertThat(warnings()).singleElement().asString().contains("flush failed");
    }

    /**
     * Out of memory in the conversion of a file (here when the new file is opened) goes on, after the partial new file
     * is deleted; the stability inspector sees it once, at the dispatch start, alone even with a disk error beside it.
     */
    @Test
    public void outOfMemoryIsInspectedOnceAtTheDispatchStart() throws Throwable
    {
        assertOutOfMemoryInspectedOnce(false);
    }

    @Test
    public void outOfMemoryWithADiskErrorIsInspectedOnceAtTheDispatchStart() throws Throwable
    {
        assertOutOfMemoryInspectedOnce(true);
    }

    private void assertOutOfMemoryInspectedOnce(boolean withDiskError) throws Throwable
    {
        createFixtureSchema(DseVersion.DSE_6_8_65);
        Path dseFile = install(DseVersion.DSE_6_8_65);
        List<String> before = list();
        OutOfMemoryError oom = new OutOfMemoryError("test");
        long now = now(DseVersion.DSE_6_8_65);
        DseHintsConverter converter = new DseHintsConverter(directory, ImmutableMap.of(), id -> true, id -> null, handedOver::add, (dir, descriptor) -> {
            Files.createFile(descriptor.file(dir).toPath());
            RuntimeException e = new RuntimeException(oom);
            if (withDiskError)
                e.addSuppressed(new FSWriteError(new IOException("disk error"), descriptor.fileName()));
            throw e;
        }, Files::delete);
        List<Throwable> inspected = new ArrayList<>();
        BiConsumer<Throwable, Boolean> previousHandler = JVMStabilityInspector.getGlobalErrorHandler();
        List<Throwable> handled = new ArrayList<>();
        try
        {
            JVMStabilityInspector.setGlobalErrorHandler((error, uncaught) -> inspected.add(error));
            KillerForTests killer = withDiskFailurePolicyDie(handled, () -> {
                assertThatThrownBy(() -> converter.convert(dseFile, now)).isInstanceOf(RuntimeException.class).hasCause(oom);
                assertThat(inspected).as("inspected by the conversion of the file").isEmpty();
                assertThatThrownBy(() -> DseHintsConverter.convertAtDispatchStart(() -> converter.convertAll(HintsCatalog::dseHintsFiles, now)))
                .isSameAs(oom);
            });
            // holds only because the recording handler replaces the default one, the only caller of the killer
            assertThat(killer.wasKilled()).isFalse();
        }
        finally
        {
            JVMStabilityInspector.setGlobalErrorHandler(previousHandler);
        }
        assertThat(inspected).containsExactly(oom);
        // one per conversion of the file: the direct call and the one through the dispatch start
        assertThat(warnings()).hasSize(2).allSatisfy(w -> assertThat(w).contains("unable to convert the hints file")
                                                                     .contains("java.lang.OutOfMemoryError: test"));
        assertThat(handled).as("disk failure handler calls").isEmpty();
        assertThat(list()).containsExactlyInAnyOrderElementsOf(before);
        assertThat(handedOver).isEmpty();
    }

    /** The guard of the dispatch start spares a disk error too. */
    @Test
    public void aDiskErrorOutsideTheFilesNeverStopsTheStart() throws Throwable
    {
        List<Throwable> handled = new ArrayList<>();
        KillerForTests killer = withDiskFailurePolicyDie(handled, () -> DseHintsConverter.convertAtDispatchStart(() -> {
            throw new FSReadError(new IOException("listing disk error"), directory.toString());
        }));

        assertThat(killer.wasKilled()).isFalse();
        assertThat(handled).isEmpty();
        assertThat(warnings()).singleElement().asString().contains("listing disk error");
    }

    /**
     * Runs the body with {@code disk_failure_policy: die}, a test killer and a recording disk failure handler, all
     * restored after it; returns the killer.
     */
    private static KillerForTests withDiskFailurePolicyDie(List<Throwable> handled, ThrowingRunnable body) throws Throwable
    {
        return withDiskFailurePolicy(Config.DiskFailurePolicy.die, handled, body);
    }

    /** As {@link #withDiskFailurePolicyDie}, with the given policy. */
    private static KillerForTests withDiskFailurePolicy(Config.DiskFailurePolicy policy, List<Throwable> handled, ThrowingRunnable body) throws Throwable
    {
        Config.DiskFailurePolicy previousPolicy = DatabaseDescriptor.getDiskFailurePolicy();
        KillerForTests killer = new KillerForTests();
        JVMKiller previousKiller = JVMStabilityInspector.replaceKiller(killer);
        FileUtils.setFSErrorHandler(new FSErrorHandler()
        {
            public void handleCorruptSSTable(CorruptSSTableException e)
            {
                handled.add(e);
            }

            public void handleFSError(FSError e)
            {
                handled.add(e);
            }
        });
        try
        {
            DatabaseDescriptor.setDiskFailurePolicy(policy);
            body.run();
            return killer;
        }
        finally
        {
            // FileUtils has no getter for the handler; the unit-test JVM has none set (the daemon sets it at its start)
            FileUtils.setFSErrorHandler(null);
            JVMStabilityInspector.replaceKiller(previousKiller);
            DatabaseDescriptor.setDiskFailurePolicy(previousPolicy);
        }
    }

    private interface ThrowingRunnable
    {
        void run() throws Throwable;
    }

    /** Past the commit point the new file is the only copy of the hints: a failure keeps it for the next start. */
    @Test
    public void aFailureAfterTheDseFileIsDeletedKeepsTheNewFile() throws Throwable
    {
        createFixtureSchema(DseVersion.DSE_6_9_26);
        Path dseFile = install(DseVersion.DSE_6_9_26);
        List<HintsDescriptor> offered = new ArrayList<>();
        DseHintsConverter converter = new DseHintsConverter(directory, ImmutableMap.of(), id -> true, id -> null, d -> {
            offered.add(d);
            throw new FSWriteError(new IOException("no space left"), d.fileName());
        });

        assertThat(converter.convert(dseFile, now(DseVersion.DSE_6_9_26))).as("converted, its dispatch left to the next start").isNotNull();

        assertThat(offered).hasSize(1);
        assertThat(dseFile).doesNotExist();
        handedOver.addAll(offered);
        assertThat(list()).containsExactlyInAnyOrderElementsOf(expectedNewFiles());
        assertThat(warnings()).singleElement().asString()
                              .startsWith("DSE 6 compatibility mode: converted the hints file " + dseFile.getFileName() + " written by DataStax Enterprise 6 for host ")
                              .contains("into " + offered.get(0).fileName() + " and deleted it, but could not hand the new file to the hints dispatch")
                              .contains("no space left")
                              .endsWith("It is dispatched after the next start of this node.");
    }

    @Test
    public void aFileWhoseDescriptorIsNotDsesIsKept() throws Throwable
    {
        Path file = DseFixtures.writeDseHintsFile(DseVersion.DSE_6_8_65, directory.toPath(), UUID.randomUUID(), 1L, 2L, 2, "{}");
        byte[] before = Files.readAllBytes(file);

        assertThat(converter(id -> true).convert(file, now(DseVersion.DSE_6_8_65))).isNull();

        assertThat(Files.readAllBytes(file)).isEqualTo(before);
        assertThat(list()).containsExactly(file.getFileName().toString());
        assertThat(warnings()).singleElement().asString().contains("its descriptor has version 2, not DSE's -1");
    }

    @Test
    public void aCompressedDseFileIsKept() throws Throwable
    {
        Path file = DseFixtures.writeDseHintsFile(DseVersion.DSE_6_8_65, directory.toPath(), UUID.randomUUID(), 1L, 2L, -1,
                                                  "{\"compression\":{\"class_name\":\"LZ4Compressor\"}}");

        assertThat(converter(id -> true).convert(file, now(DseVersion.DSE_6_8_65))).isNull();

        assertThat(list()).containsExactly(file.getFileName().toString());
        assertThat(warnings()).singleElement().asString()
                              .contains("its descriptor has parameters {compression={class_name=LZ4Compressor}} (compression or encryption)");
    }

    @Test
    public void aRecordWhoseSizeFailsItsChecksumKeepsTheFile() throws Throwable
    {
        Path dseFile = install(DseVersion.DSE_6_8_65);
        byte[] bytes = Files.readAllBytes(dseFile);
        bytes[HEADER_SIZE + Integer.BYTES] ^= 0x01; // the CRC32 of the size of the first record
        Files.write(dseFile, bytes);

        assertThat(converter(id -> true).convert(dseFile, now(DseVersion.DSE_6_8_65))).isNull();

        assertThat(Files.readAllBytes(dseFile)).isEqualTo(bytes);
        assertThat(warnings()).singleElement().asString().contains("the record at offset " + HEADER_SIZE + " fails the checksum of its size");
    }

    @Test
    public void aNegativeSizeKeepsTheFile() throws Throwable
    {
        Path dseFile = install(DseVersion.DSE_6_8_65);
        byte[] bytes = Files.readAllBytes(dseFile);
        // the first record's size set to -1, with a valid CRC32 of the size
        CRC32 crc = new CRC32();
        crc.update(new byte[]{ -1, -1, -1, -1 });
        ByteBuffer.wrap(bytes).putInt(HEADER_SIZE, -1).putInt(HEADER_SIZE + Integer.BYTES, (int) crc.getValue());
        Files.write(dseFile, bytes);

        assertThat(converter(id -> true).convert(dseFile, now(DseVersion.DSE_6_8_65))).isNull();

        assertThat(Files.readAllBytes(dseFile)).isEqualTo(bytes);
        assertThat(warnings()).singleElement().asString().contains("the record at offset " + HEADER_SIZE + " is cut in its hint (size -1)");
    }

    /**
     * The TTL is the smaller of the gc grace seconds the hint carries and the table's: with the table's raised to 30
     * days, the fixture table hints (10 days in the hint) are expired 11 days after they were created, those of
     * {@code system_auth.role_permissions} (90 days) are not.
     */
    @Test
    public void theGcGraceSecondsOfTheHintBoundItsTtl() throws Throwable
    {
        createFixtureSchema(DseVersion.DSE_6_8_65);
        execute("ALTER TABLE " + FIXTURE_KEYSPACE + ".t WITH gc_grace_seconds = 2592000");
        Path dseFile = install(DseVersion.DSE_6_8_65);
        Expected expected = expected(DseVersion.DSE_6_8_65, TableId.fromUUID(DseFixtures.fixtureTableId(DseVersion.DSE_6_8_65)));

        DseHintsConverter.Counts counts = converter(id -> true).convert(dseFile, lastCreationTime(DseVersion.DSE_6_8_65) + TimeUnit.DAYS.toMillis(11));

        assertThat(counts).isNotNull();
        assertThat(counts.expired).isEqualTo(expected.fixtureHints).isPositive();
        assertThat(counts.converted).isEqualTo(expected.converted - expected.fixtureHints).isPositive();
    }

    /** The default ring check also accepts a host id known only from {@code system.peers}, as imported from DSE. */
    @Test
    public void dse6ModeConvertsForAHostKnownOnlyFromThePeersTable() throws Throwable
    {
        createFixtureSchema(DseVersion.DSE_6_8_65);
        UUID hostId = UUID.randomUUID();
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.86");
        long timestamp = currentTimeMillis();
        Path dseFile = DseFixtures.writeDseHintsFile(DseVersion.DSE_6_8_65, directory.toPath(), hostId, timestamp, timestamp);
        HintsCatalog catalog = HintsCatalog.load(directory, ImmutableMap.of());
        assertThat(StorageService.instance.getEndpointForHostId(hostId)).isNull();
        Nodes.peers().update(peer, info -> info.setHostId(hostId), true);
        try
        {
            assertThat(SystemKeyspace.loadHostIds()).containsEntry(peer, hostId);
            DseHintsConverter.Summary summary = withMode(InternodeCompatibilityMode.DSE_6, () -> DseHintsConverter.convertIfDse6(catalog));
            assertThat(summary.hints.unknownHost).isZero();
            assertThat(summary.hints.converted).isPositive();
        }
        finally
        {
            Nodes.peers().remove(peer, true, false);
        }
        assertThat(dseFile).doesNotExist();
        assertThat(catalog.getNullable(hostId)).isNotNull();
    }

    /** A host id neither in the token metadata nor in {@code system.peers}: the default ring check drops its hints. */
    @Test
    public void dse6ModeDropsTheHintsForAnUnknownHost() throws Throwable
    {
        createFixtureSchema(DseVersion.DSE_6_8_65);
        UUID hostId = UUID.randomUUID();
        long timestamp = currentTimeMillis();
        Path dseFile = DseFixtures.writeDseHintsFile(DseVersion.DSE_6_8_65, directory.toPath(), hostId, timestamp, timestamp);
        int records = DseFixtures.hintsRecords(DseVersion.DSE_6_8_65).size();
        HintsCatalog catalog = HintsCatalog.load(directory, ImmutableMap.of());

        DseHintsConverter.Summary summary = withMode(InternodeCompatibilityMode.DSE_6, () -> DseHintsConverter.convertIfDse6(catalog));

        assertThat(summary.hints.unknownHost).isEqualTo(records);
        assertThat(summary.hints.converted).isZero();
        assertThat(dseFile).doesNotExist();
        assertThat(catalog.getNullable(hostId)).isNull();
    }

    @Test
    public void aNameTakenByAnInterruptedConversionMovesTheNewFileToTheNextTimestamp() throws Throwable
    {
        createFixtureSchema(DseVersion.DSE_6_9_26);
        Path dseFile = install(DseVersion.DSE_6_9_26);
        HintsDescriptor dse = readDescriptor(dseFile);
        // a name is taken by any of the three files of a hints file of this software
        List<Path> placeholders = new ArrayList<>();
        placeholders.add(directory.toPath().resolve(new HintsDescriptor(dse.hostId, dse.timestamp, ImmutableMap.of()).fileName()));
        placeholders.add(directory.toPath().resolve(new HintsDescriptor(dse.hostId, dse.timestamp + 1, ImmutableMap.of()).checksumFileName()));
        placeholders.add(directory.toPath().resolve(new HintsDescriptor(dse.hostId, dse.timestamp + 2, ImmutableMap.of()).statisticsFileName()));
        for (Path placeholder : placeholders)
            Files.createFile(placeholder);

        assertThat(converter(id -> true).convert(dseFile, now(DseVersion.DSE_6_9_26))).isNotNull();

        assertThat(handedOver).singleElement().satisfies(d -> {
            assertThat(d.hostId).isEqualTo(dse.hostId);
            assertThat(d.timestamp).isEqualTo(dse.timestamp + 3);
        });
        for (Path placeholder : placeholders)
            assertThat(placeholder).exists().isEmptyFile();
    }

    @Test
    public void bothFilesInOneRunLogOneLineEachAndASummary() throws Throwable
    {
        // only the 6.8.65 fixture table exists: the hints of the 6.9.26 one are for an unknown table
        createFixtureSchema(DseVersion.DSE_6_8_65);
        Path first = install(DseVersion.DSE_6_8_65);
        Path second = install(DseVersion.DSE_6_9_26);
        long now = Math.max(now(DseVersion.DSE_6_8_65), now(DseVersion.DSE_6_9_26));
        Expected one = expected(DseVersion.DSE_6_8_65, TableId.fromUUID(DseFixtures.fixtureTableId(DseVersion.DSE_6_8_65)));
        Expected two = expected(DseVersion.DSE_6_9_26, null);

        DseHintsConverter.Summary summary = converter(id -> true).convertAll(HintsCatalog::dseHintsFiles, now);

        assertThat(summary.filesFound).isEqualTo(2);
        assertThat(summary.filesConverted).isEqualTo(2);
        assertThat(summary.filesKept).isZero();
        assertThat(summary.hints.converted).isEqualTo(one.converted + two.converted);
        assertThat(summary.hints.unknownTable).isEqualTo(one.unknownTable + two.unknownTable);
        assertThat(summary.hints.unknownHost).isZero();
        assertThat(summary.hints.expired).isZero();
        assertThat(handedOver).hasSize(2);

        List<String> infos = messages(Level.INFO);
        assertThat(infos).hasSize(4);
        assertThat(infos.remove(0)).isEqualTo("DSE 6 compatibility mode: converting 2 hints file(s) written by DataStax Enterprise 6 in " + directory +
                                              " (" + (Files.size(DseFixtures.hintsFile(DseVersion.DSE_6_8_65)) + Files.size(DseFixtures.hintsFile(DseVersion.DSE_6_9_26))) +
                                              " bytes) before the hints dispatch starts");
        // the files are converted in the order of their names, the host id first
        assertThat(infos.get(0)).startsWith("DSE 6 compatibility mode: converted the hints file " + second.getFileName() + " written by DataStax Enterprise 6 for host ")
                                .contains(two.converted + " hint(s) written to ")
                                .contains("(0 for a host not in the ring, " + two.unknownTable + " for an unknown table, 0 expired); deleted it and its companion files");
        assertThat(infos.get(1)).startsWith("DSE 6 compatibility mode: converted the hints file " + first.getFileName() + " written by DataStax Enterprise 6 for host ")
                                .contains(one.converted + " hint(s) written to ")
                                .contains("(0 for a host not in the ring, " + one.unknownTable + " for an unknown table, 0 expired); deleted it and its companion files");
        assertThat(infos.get(2)).isEqualTo("DSE 6 compatibility mode: 2 hints file(s) written by DataStax Enterprise 6 found in " + directory +
                                           ", 2 converted and deleted, 0 left in place after a failure; " + summary.hints.converted +
                                           " hint(s) converted, " + summary.hints.unknownTable + " dropped (0 for a host not in the ring, " +
                                           summary.hints.unknownTable + " for an unknown table, 0 expired)");
        assertThat(list()).containsExactlyInAnyOrderElementsOf(expectedNewFiles());
    }

    @Test
    public void noDseFileLogsNothing()
    {
        DseHintsConverter.Summary summary = converter(id -> true).convertAll(HintsCatalog::dseHintsFiles, 0);
        assertThat(summary.filesFound).isZero();
        assertThat(appender.list).isEmpty();
    }

    @Test
    public void aListingFailureIsLoggedAndNotFatal() throws IOException
    {
        // a regular file where the directory should be: listing it fails with an IOException
        File notADirectory = new File(folder.newFile());
        assertListingFailureLogged(notADirectory, HintsCatalog::dseHintsFiles);
    }

    @Test
    public void aFailureWhileIteratingTheListingIsLoggedAndNotFatal()
    {
        // Files.list reports an I/O error met while iterating the directory as an UncheckedIOException
        assertListingFailureLogged(directory, dir -> { throw new UncheckedIOException(new IOException("read error")); });
    }

    @Test
    public void noneModeLeavesTheDseFilesAlone() throws Throwable
    {
        Path dseFile = install(DseVersion.DSE_6_8_65);
        Path second = install(DseVersion.DSE_6_9_26);
        List<String> before = list();
        byte[] bytes = Files.readAllBytes(dseFile);

        HintsCatalog catalog = HintsCatalog.load(directory, ImmutableMap.of());
        assertThat(withMode(InternodeCompatibilityMode.NONE, () -> DseHintsConverter.convertIfDse6(catalog, now(DseVersion.DSE_6_8_65)))).isNull();
        // and the entry point of the dispatch start
        withMode(InternodeCompatibilityMode.NONE, () -> {
            DseHintsConverter.convertAtDispatchStart(catalog);
            return null;
        });

        assertThat(list()).containsExactlyInAnyOrderElementsOf(before).contains(second.getFileName().toString());
        assertThat(Files.readAllBytes(dseFile)).isEqualTo(bytes);
        assertThat(catalog.stores().count()).isZero();
        assertThat(appender.list).isEmpty();
    }

    /**
     * The start-up path in {@code DSE_6}, on the clock: a DSE file with hints created now for a peer in the token
     * metadata (the 6.8.65 hints, written for a host id of the test) is converted and the new file lands in the
     * catalog's store of that host, ready for dispatch; the default ring check drops nothing.
     */
    @Test
    public void dse6ModeHandsTheConvertedFileToTheCatalog() throws Throwable
    {
        createFixtureSchema(DseVersion.DSE_6_8_65);
        UUID hostId = UUID.randomUUID();
        long timestamp = currentTimeMillis();
        Path dseFile = DseFixtures.writeDseHintsFile(DseVersion.DSE_6_8_65, directory.toPath(), hostId, timestamp, timestamp);
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.85");
        Expected expected = expected(DseVersion.DSE_6_8_65, TableId.fromUUID(DseFixtures.fixtureTableId(DseVersion.DSE_6_8_65)));
        HintsCatalog catalog = HintsCatalog.load(directory, ImmutableMap.of());
        StorageService.instance.getTokenMetadata().updateHostId(hostId, peer);
        try
        {
            DseHintsConverter.Summary summary = withMode(InternodeCompatibilityMode.DSE_6, () -> DseHintsConverter.convertIfDse6(catalog));
            assertThat(summary.filesConverted).isEqualTo(1);
            assertThat(summary.hints.converted).isEqualTo(expected.converted);
            assertThat(summary.hints.unknownTable).isEqualTo(expected.unknownTable);
            assertThat(summary.hints.unknownHost).isZero();
            assertThat(summary.hints.expired).isZero();
        }
        finally
        {
            StorageService.instance.getTokenMetadata().removeEndpoint(peer);
        }
        assertThat(dseFile).doesNotExist();
        HintsStore store = catalog.getNullable(hostId);
        assertThat(store).isNotNull();
        assertThat(store.hasFiles()).isTrue();
        HintsDescriptor converted = store.poll();
        assertThat(converted.fileName()).isEqualTo(hostId + "-" + timestamp + '-' + HintsDescriptor.currentStorageVersion() + ".hints");
        assertThat(converted.file(directory).exists()).isTrue();
        assertThat(messages(Level.INFO)).anyMatch(m -> m.contains("for host " + hostId + " (" + peer + "): " + expected.converted + " hint(s) written to " + converted.fileName()));
    }

    /** A DSE file for this node's own host id holds no hint any peer needs: the default ring check drops them all. */
    @Test
    public void dse6ModeDropsTheHintsForThisNode() throws Throwable
    {
        createFixtureSchema(DseVersion.DSE_6_8_65);
        UUID local = SystemKeyspace.getLocalHostId();
        assertThat(local).isNotNull();
        long timestamp = currentTimeMillis();
        Path dseFile = DseFixtures.writeDseHintsFile(DseVersion.DSE_6_8_65, directory.toPath(), local, timestamp, timestamp);
        int records = DseFixtures.hintsRecords(DseVersion.DSE_6_8_65).size();
        HintsCatalog catalog = HintsCatalog.load(directory, ImmutableMap.of());

        DseHintsConverter.Summary summary = withMode(InternodeCompatibilityMode.DSE_6, () -> DseHintsConverter.convertIfDse6(catalog));

        assertThat(summary.filesConverted).isEqualTo(1);
        assertThat(summary.hints.unknownHost).isEqualTo(records);
        assertThat(summary.hints.converted).isZero();
        assertThat(dseFile).doesNotExist();
        assertThat(list()).isEmpty();
        assertThat(catalog.stores().count()).isZero();
    }

    /** Converts the fixture of a version, checks the counts, the new file and its hints, and that the DSE files are gone. */
    private void assertConvertedAndDeleted(DseVersion version) throws Throwable
    {
        createFixtureSchema(version);
        TableId fixtureTable = TableId.fromUUID(DseFixtures.fixtureTableId(version));
        Path dseFile = install(version);
        HintsDescriptor dse = readDescriptor(dseFile);
        Expected expected = expected(version, fixtureTable);
        assertThat(expected.converted).isPositive();

        DseHintsConverter.Counts counts = converter(id -> true).convert(dseFile, now(version));

        assertThat(counts).isNotNull();
        assertThat(counts.converted).isEqualTo(expected.converted);
        assertThat(counts.unknownTable).isEqualTo(expected.unknownTable);
        assertThat(counts.unknownHost).isZero();
        assertThat(counts.expired).isZero();
        assertThat(list()).containsExactlyInAnyOrderElementsOf(expectedNewFiles());
        assertThat(handedOver).singleElement().satisfies(d -> {
            assertThat(d.hostId).isEqualTo(dse.hostId);
            assertThat(d.timestamp).isEqualTo(dse.timestamp);
            assertThat(d.version).isEqualTo(HintsDescriptor.currentStorageVersion());
        });

        // the new file holds the converted hints, with their creation time and gc grace seconds, in this software's layout
        HintsDescriptor converted = handedOver.get(0);
        Path newFile = converted.file(directory).toPath();
        assertThat(readDescriptor(newFile).version).isEqualTo(converted.version);
        List<byte[]> written = DseFixtures.hintsRecords(newFile);
        assertThat(written).hasSize(expected.converted);
        List<Hint> fixtureHints = new ArrayList<>();
        List<String> writtenHeaders = new ArrayList<>();
        for (byte[] record : written)
        {
            try (DataInputBuffer in = new DataInputBuffer(record))
            {
                Hint hint = Hint.serializer.deserialize(in, converted.messagingVersion());
                assertThat(in.available()).isZero();
                writtenHeaders.add(hint.creationTime + "/" + hint.gcgs + '/' + hint.mutation.getTableIds());
                if (hint.mutation.getTableIds().contains(fixtureTable))
                    fixtureHints.add(hint);
            }
        }
        assertThat(writtenHeaders).containsExactlyElementsOf(expected.headers);
        assertThat(fixtureHints.size() % DseFixtures.FIXTURE_MUTATIONS_PER_RUN).isZero();

        for (Hint hint : fixtureHints)
            hint.mutation.apply();
        String t = FIXTURE_KEYSPACE + ".t";
        assertRows(execute("SELECT count(*) FROM " + t), row((long) DseFixtures.COLLECTION_TABLE_COUNT_STAR));
        assertRows(execute("SELECT id, ck, s FROM " + t + " WHERE id = 3"), row(3, null, 30));
        assertRows(execute("SELECT id, ck, v, n, s FROM " + t + " WHERE id = 100"),
                   row(100, "ck1", "val199", 19900L, 1000),
                   row(100, "ck2", "val200", 20000L, 1000));

        assertThat(messages(Level.INFO)).singleElement().asString()
                                        .isEqualTo("DSE 6 compatibility mode: converted the hints file " + dseFile.getFileName() +
                                                   " written by DataStax Enterprise 6 for host " + dse.hostId + " (address unknown): " +
                                                   expected.converted + " hint(s) written to " + converted.fileName() + ", " +
                                                   expected.unknownTable + " dropped (0 for a host not in the ring, " +
                                                   expected.unknownTable + " for an unknown table, 0 expired); deleted it and its companion files");
        assertThat(warnings()).isEmpty();
    }

    private void assertDroppedForAHostNotInTheRing(DseVersion version) throws Throwable
    {
        createFixtureSchema(version);
        Path dseFile = install(version);
        int records = DseFixtures.hintsRecords(version).size();

        DseHintsConverter.Counts counts = converter(id -> false).convert(dseFile, now(version));

        assertThat(counts).isNotNull();
        assertThat(counts.unknownHost).isEqualTo(records);
        assertThat(counts.converted + counts.unknownTable + counts.expired).isZero();
        assertThat(list()).isEmpty();
        assertThat(handedOver).isEmpty();
        assertThat(messages(Level.INFO)).singleElement().asString()
                                        .contains("0 hint(s) written to no file, " + records + " dropped (" + records + " for a host not in the ring, 0 for an unknown table, 0 expired)");
    }

    /**
     * With the gc grace seconds of the fixture table lowered to a minute and the clock two minutes past the last hint,
     * every hint of the fixture table is expired; those of {@code system_auth.role_permissions} (90 days) are not.
     */
    private void assertExpiredDropped(DseVersion version) throws Throwable
    {
        createFixtureSchema(version);
        execute("ALTER TABLE " + FIXTURE_KEYSPACE + ".t WITH gc_grace_seconds = 60");
        TableId fixtureTable = TableId.fromUUID(DseFixtures.fixtureTableId(version));
        Path dseFile = install(version);
        Expected expected = expected(version, fixtureTable);

        DseHintsConverter.Counts counts = converter(id -> true).convert(dseFile, lastCreationTime(version) + 120_000);

        assertThat(counts).isNotNull();
        assertThat(counts.expired).isEqualTo(expected.fixtureHints).isPositive();
        assertThat(counts.converted).isEqualTo(expected.converted - expected.fixtureHints).isPositive();
        assertThat(counts.unknownTable).isEqualTo(expected.unknownTable);
        assertThat(counts.unknownHost).isZero();
        assertThat(DseFixtures.hintsRecords(handedOver.get(0).file(directory).toPath())).hasSize(counts.converted);
        assertThat(dseFile).doesNotExist();
    }

    /** Flips a byte of the last hint: the hints before it are written, then the new file is deleted and the DSE files kept. */
    private void assertCorruptLastHintKeepsTheFiles(DseVersion version) throws Throwable
    {
        createFixtureSchema(version);
        Path dseFile = install(version);
        byte[] bytes = Files.readAllBytes(dseFile);
        bytes[bytes.length - 4 - 10] ^= 0x5a; // inside the last hint, before its CRC32
        Files.write(dseFile, bytes);
        List<String> before = list();

        assertThat(converter(id -> true).convert(dseFile, now(version))).isNull();

        assertThat(list()).containsExactlyInAnyOrderElementsOf(before);
        assertThat(Files.readAllBytes(dseFile)).isEqualTo(bytes);
        assertThat(handedOver).isEmpty();
        assertThat(messages(Level.INFO)).isEmpty();
        assertThat(warnings()).singleElement().asString()
                              .contains("unable to convert the hints file " + dseFile.getFileName() + " written by DataStax Enterprise 6")
                              .contains("fails the checksum of its hint");
    }

    private void assertListingFailureLogged(File dir, DseHintsConverter.DseHintsFileLister lister)
    {
        DseHintsConverter converter = new DseHintsConverter(dir, ImmutableMap.of(), id -> true, id -> null, handedOver::add);
        DseHintsConverter.Summary summary = converter.convertAll(lister, 0);
        assertThat(summary.filesFound).isZero();
        assertThat(appender.list).extracting(ILoggingEvent::getFormattedMessage)
                                 .containsExactly("Unable to look for hints files written by DataStax Enterprise 6 in " + dir);
    }

    /** What the conversion of a fixture should give, read ahead of it from the records. */
    private static final class Expected
    {
        int converted;
        int unknownTable;
        int fixtureHints;
        final List<String> headers = new ArrayList<>();
    }

    /**
     * Classifies the hints of a fixture by table: the fixture table (when created here) and {@code system_auth.role_permissions}
     * are known to this test server, DSE's {@code nodesync_status} is not.
     */
    private static Expected expected(DseVersion version, TableId fixtureTable) throws IOException
    {
        assertThat(Schema.instance.getTableMetadata(ROLE_PERMISSIONS)).as("system_auth.role_permissions").isNotNull();
        assertThat(Schema.instance.getTableMetadata(NODESYNC_STATUS)).as("DSE's nodesync_status").isNull();
        Expected expected = new Expected();
        for (byte[] record : DseFixtures.hintsRecords(version))
        {
            TableId table = TableId.fromUUID(DseFixtures.hintTableId(record));
            boolean known = table.equals(ROLE_PERMISSIONS) || table.equals(fixtureTable);
            if (!known)
            {
                expected.unknownTable++;
                continue;
            }
            expected.converted++;
            if (table.equals(fixtureTable))
                expected.fixtureHints++;
            ByteBuffer raw = ByteBuffer.wrap(record);
            expected.headers.add(raw.getLong(0) + "/" + VIntCoding.getUnsignedVInt(raw, 8) + "/[" + table + ']');
        }
        return expected;
    }

    private DseHintsConverter converter(Predicate<UUID> isPeerInRing)
    {
        return new DseHintsConverter(directory, ImmutableMap.of(), isPeerInRing, id -> null, handedOver::add);
    }

    private void createFixtureSchema(DseVersion version) throws Throwable
    {
        for (String statement : DseFixtures.fixtureSchema(version))
            execute(statement);
    }

    /** Copies the hints file of a version into the test directory, with the two companion files DSE writes next to it. */
    private Path install(DseVersion version) throws IOException
    {
        Path source = DseFixtures.hintsFile(version);
        Path target = Files.copy(source, directory.toPath().resolve(source.getFileName().toString()));
        Files.write(companion(target, ".crc32"), "0".getBytes());
        Files.write(companion(target, "-Statistics.hints"), new byte[8]);
        return target;
    }

    private static Path companion(Path dseFile, String suffix)
    {
        String name = dseFile.getFileName().toString();
        return dseFile.resolveSibling(name.substring(0, name.length() - ".hints".length()) + suffix);
    }

    /** The files a successful conversion leaves: the new hints file of each handed-over descriptor and its companions. */
    private List<String> expectedNewFiles()
    {
        List<String> names = new ArrayList<>();
        for (HintsDescriptor descriptor : handedOver)
        {
            names.add(descriptor.fileName());
            names.add(descriptor.checksumFileName());
            names.add(descriptor.statisticsFileName());
        }
        return names;
    }

    private List<String> list() throws IOException
    {
        try (Stream<Path> files = Files.list(directory.toPath()))
        {
            return files.map(p -> p.getFileName().toString()).collect(Collectors.toList());
        }
    }

    private static HintsDescriptor readDescriptor(Path file) throws IOException
    {
        try (FileInputStreamPlus in = new FileInputStreamPlus(file))
        {
            return HintsDescriptor.deserialize(in);
        }
    }

    /** One second after the last hint of the fixture was created: every hint is live. */
    private static long now(DseVersion version) throws IOException
    {
        return lastCreationTime(version) + 1000;
    }

    private static long lastCreationTime(DseVersion version) throws IOException
    {
        long last = Long.MIN_VALUE;
        for (byte[] record : DseFixtures.hintsRecords(version))
            last = Math.max(last, ByteBuffer.wrap(record).getLong(0));
        return last;
    }

    private List<String> messages(Level level)
    {
        return appender.list.stream()
                            .filter(event -> event.getLevel() == level)
                            .map(ILoggingEvent::getFormattedMessage)
                            .collect(Collectors.toList());
    }

    private List<String> warnings()
    {
        return messages(Level.WARN);
    }

    private interface ThrowingSupplier<T>
    {
        T get() throws Throwable;
    }

    private static <T> T withMode(InternodeCompatibilityMode mode, ThrowingSupplier<T> body) throws Throwable
    {
        InternodeCompatibilityMode previous = DatabaseDescriptor.getInternodeCompatibilityMode();
        try
        {
            DatabaseDescriptor.setInternodeCompatibilityMode(mode);
            return body.get();
        }
        finally
        {
            DatabaseDescriptor.setInternodeCompatibilityMode(previous);
        }
    }
}
