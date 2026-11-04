/*
 * Copyright DataStax, Inc.
 *
 * Please see the included license file for details.
 */

package org.apache.cassandra.tools;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.hamcrest.Matchers;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.RandomPartitioner;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.metadata.MetadataComponent;
import org.apache.cassandra.io.sstable.metadata.MetadataType;
import org.apache.cassandra.io.sstable.metadata.ValidationMetadata;
import org.apache.cassandra.io.util.FileUtils;

import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.containsString;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;

public class StandaloneRegraderTest extends CQLTester
{

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    @Test
    public void regraderInvalidArguments() throws IOException
    {
        regraderInvalidArguments("Missing arguments");
        regraderInvalidArguments("Missing arguments",
                                 "keyspace");
        regraderInvalidArguments("Too many arguments",
                                 "keyspace", "table", "snapshot", "superfluous_argument");

        regraderInvalidArguments("Unknown keyspace/table foo.bar",
                                 "foo", "bar");

        regraderInvalidArguments("Missing arguments",
                                 "--sstable-files", "some-path");
        regraderInvalidArguments("Missing arguments",
                                 "keyspace",
                                 "--sstable-files", "some-path");
        regraderInvalidArguments("Too many arguments",
                                 "keyspace", "table", "superfluous_argument",
                                 "--sstable-files", "some-path");

        regraderInvalidArguments("Argument '/some/non/existing/path/in/the/universe' is not a readable file or directory",
                                 "keyspace", "table",
                                 "--sstable-files", "/some/non/existing/path/in/the/universe");

        regraderInvalidArguments("--backups option is not valid with --sstable-files option",
                                 "keyspace", "table",
                                 "--sstable-files", "/some/non/existing/path/in/the/universe",
                                 "--backups");

        regraderInvalidArguments("--schema option is not supported without --sstable-files. Use --sstable-files to specify the sstable directories or files.",
                                 "keyspace", "table",
                                 "--schema", "/some/non/existing/path/in/the/universe");

        regraderInvalidArguments("--temp-storage option is not supported without --schema and --sstable-files.",
                                 "keyspace", "table",
                                 "--temp-storage", "/tmp/foo/bar/test/baz");

        File schemaFile = temporaryFolder.newFile();
        FileUtils.write(schemaFile, Collections.singletonList("CREATE KEYSPACE world WITH REPLICATION = { 'class' : 'SimpleStrategy', 'replication_factor' : 1 }"));
        File emptyFolder = temporaryFolder.newFolder();
        File tempStorage = temporaryFolder.newFolder();
        File nonEmptyFolder = temporaryFolder.newFolder();
        assertTrue(new File(nonEmptyFolder, "some file").createNewFile());

        regraderInvalidArguments(String.format("Temporary storage-directory %s is not empty, but must be empty", nonEmptyFolder.getAbsolutePath()),
                                 "keyspace", "table",
                                 "--sstable-files", emptyFolder.getAbsolutePath(),
                                 "--schema", schemaFile.getAbsolutePath(),
                                 "--temp-storage", nonEmptyFolder.getAbsolutePath());

        // schema file does not contain the definition for the table 'keyspace.table'
        regraderInvalidArguments("Unknown keyspace/table keyspace.table",
                                 "keyspace", "table",
                                 "--sstable-files", emptyFolder.getAbsolutePath(),
                                 "--schema", schemaFile.getAbsolutePath(),
                                 "--temp-storage", tempStorage.getAbsolutePath());

        // The shutdown-hook should delete the temp-storage directory
        assertFalse(tempStorage.exists());

        // could not use temp-storage directory (not read/writable)
        assertTrue(tempStorage.mkdirs());
        try
        {
            Files.setPosixFilePermissions(tempStorage.toPath(), PosixFilePermissions.fromString("---------"));
            regraderInvalidArguments(String.format("Temporary storage-directory %s is not read/writeable", tempStorage.getAbsolutePath()),
                                     "keyspace", "table",
                                     "--sstable-files", emptyFolder.getAbsolutePath(),
                                     "--schema", schemaFile.getAbsolutePath(),
                                     "--temp-storage", tempStorage.getAbsolutePath());
        }
        finally
        {
            Files.setPosixFilePermissions(tempStorage.toPath(), PosixFilePermissions.fromString("rwxr-xr-x"));
        }

        // could not create tempStorage2 (because its parent directory is not writable)
        File tempStorage2 = new File(tempStorage, "subdir");
        try
        {
            Files.setPosixFilePermissions(tempStorage.toPath(), PosixFilePermissions.fromString("---------"));
            regraderInvalidArguments(String.format("Failed to create/use temporary storage-directory %s: java.nio.file.AccessDeniedException:", tempStorage2.getAbsolutePath()),
                                     "keyspace", "table",
                                     "--sstable-files", emptyFolder.getAbsolutePath(),
                                     "--schema", schemaFile.getAbsolutePath(),
                                     "--temp-storage", tempStorage2.getAbsolutePath());
        }
        finally
        {
            Files.setPosixFilePermissions(tempStorage.toPath(), PosixFilePermissions.fromString("rwxr-xr-x"));
        }
    }

    private void regraderInvalidArguments(String expectedErrorMessage,
                                          String... arguments)
    {
        try (ToolRunner runner = invokeTool(Stream.concat(Stream.of(resolveFromDseDbRoot("bin/sstableupgrade").toString()),
                                                          Arrays.stream(arguments))
                                                  .collect(Collectors.toList())))
        {
            runner.waitFor(30, TimeUnit.SECONDS);
            assertEquals("Expect exit code 1", 1, runner.getExitCode());
            assertThat(runner.getStderr(),
                       containsString(expectedErrorMessage));
        }
    }

    @Test
    public void regradeWrongPartitioner() throws Throwable
    {
        String table = createTable("CREATE TABLE %s (pk int PRIMARY KEY, val text)");
        for (int i = 0; i < 10; i++)
            execute(String.format("INSERT INTO %%s (pk, val) VALUES (%d, '%s')", i, "foo bar baz " + i));

        ColumnFamilyStore store = getCurrentColumnFamilyStore(KEYSPACE);
        store.forceBlockingFlush();
        store.snapshotWithoutFlush("test-snapshot");

        Path schemaFile = store.getDirectories().getSnapshotSchemaFile("test-snapshot").toPath();
        Path snapshotDir = schemaFile.getParent();
        Path sstable;
        try (Stream<Path> pathStream = Files.list(snapshotDir)
                                            .filter(p -> p.getFileName().toString().endsWith("-Data.db")))
        {
            sstable = pathStream.findFirst().orElseThrow(() -> new AssertionError("no sstable in snapshot"));
        }
        Descriptor desc = Descriptor.fromFilename(sstable.toFile());
        Map<MetadataType, MetadataComponent> allMetadata = desc.getMetadataSerializer().deserialize(desc, EnumSet.allOf(MetadataType.class));
        ValidationMetadata validationMeta = (ValidationMetadata) allMetadata.get(MetadataType.VALIDATION);
        validationMeta = new ValidationMetadata(RandomPartitioner.class.getName(), validationMeta.bloomFilterFPChance);
        allMetadata.put(MetadataType.VALIDATION, validationMeta);
        desc.getMetadataSerializer().rewriteSSTableMetadata(desc, allMetadata);

        // schema file does not contain the definition for the table 'keyspace.table'
        regraderInvalidArguments(String.format("Error Loading %s: sstable uses partitioner '%s', which is incompatible to '%s'",
                                               desc.toString(),
                                               RandomPartitioner.class.getName(),
                                               Murmur3Partitioner.class.getName()),
                                 KEYSPACE, table,
                                 "--sstable-files", snapshotDir.toString(),
                                 "--schema", schemaFile.toString());
    }

    @Test
    public void downgradeUpgradeRoundtripWithSchemaCqlTest() throws Throwable
    {
        String table = createTable("CREATE TABLE %s (pk int PRIMARY KEY, val text) " +
                                   "WITH compaction = {'class': 'MemoryOnlyStrategy', 'mos_min_threshold':'2', 'mos_max_threshold':'32'}");
        for (int i = 0; i < 1000; i++)
            execute(String.format("INSERT INTO %%s (pk, val) VALUES (%d, '%s')", i, "foo bar baz " + i));

        ColumnFamilyStore store = getCurrentColumnFamilyStore(KEYSPACE);
        store.forceBlockingFlush();
        store.snapshotWithoutFlush("test-snapshot");

        Path tempDir = temporaryFolder.newFolder().toPath();
        Path outputDowngradeDir = Files.createDirectories(tempDir.resolve("output-down"));
        Path outputUpgradeDir = Files.createDirectories(tempDir.resolve("output-up"));
        Path tempStorage = tempDir.resolve("temp-storage");
        Path schemaFile = store.getDirectories().getSnapshotSchemaFile("test-snapshot").toPath();
        Path snapshotDir = schemaFile.getParent();

        try (ToolRunner runner = invokeTool(resolveFromDseDbRoot("bin/sstabledowngrade").toString(),
                                            "-k",
                                            "-o", outputDowngradeDir.toString(),
                                            "--schema", schemaFile.toString(),
                                            "--sstable-files", snapshotDir.toString(),
                                            "--temp-storage", tempStorage.toString(),
                                            KEYSPACE,
                                            table))
        {
            runner.waitAndAssertOnExitCode();

            assertThat("Tool: " + runner.argsToLogString(),
                       runner.getStdout(),
                       Matchers.allOf(anyOf(containsString("Found 1 sstables to rewrite."), containsString("Found 2 sstables to rewrite.")),
                                      containsString("Loaded 1 statements from " + schemaFile.toString()),
                                      containsString("Rewrite of "),
                                      containsString("to " + SSTableFormat.ossDowngradeVersion().getType() + '/' + SSTableFormat.ossDowngradeVersion())));
        }

        assertFalse("temp-storage directory must not exist", Files.exists(tempStorage));

        Descriptor descriptor = new Directories(store.metadata(), Collections.singleton(new Directories.DataDirectory(outputDowngradeDir.toFile())))
                .sstableLister(Directories.OnTxnErr.THROW)
                .skipTemporary(true) // avoid previous version sstables that were not yet garbage-collected
                .list()
                .keySet()
                .stream()
                .findFirst()
                .orElseThrow(() -> new AssertionError("No sstable written"));
        assertEquals(SSTableFormat.ossDowngradeVersion(), descriptor.version);

        // similar test for sstableupgrade

        Path upgradeInputDir = outputDowngradeDir.resolve(KEYSPACE).resolve(table + '-' + store.metadata().id.toHexString());

        try (ToolRunner runner = invokeTool(resolveFromDseDbRoot("bin/sstableupgrade").toString(),
                                            "-k",
                                            "-o", outputUpgradeDir.toString(),
                                            "--schema", schemaFile.toString(),
                                            "--sstable-files", upgradeInputDir.toString(),
                                            "--temp-storage", tempStorage.toString(),
                                            KEYSPACE,
                                            table))
        {
            runner.waitAndAssertOnExitCode();

            assertThat("Tool: " + runner.argsToLogString(),
                       runner.getStdout(),
                       Matchers.allOf(anyOf(containsString("Found 1 sstables to rewrite."), containsString("Found 2 sstables to rewrite.")),
                                      containsString("Loaded 1 statements from " + schemaFile.toString()),
                                      containsString("Rewrite of "),
                                      containsString("to " + SSTableFormat.current().getType() + '/' + SSTableFormat.current().getLatestVersion())));
        }

        assertFalse("temp-storage directory must not exist", Files.exists(tempStorage));

        descriptor = new Directories(store.metadata(), Collections.singleton(new Directories.DataDirectory(outputUpgradeDir.toFile())))
                .sstableLister(Directories.OnTxnErr.THROW)
                .skipTemporary(true) // avoid previous version sstables that were not yet garbage-collected
                .list()
                .keySet()
                .stream()
                .findFirst()
                .orElseThrow(() -> new AssertionError("No sstable written"));
        assertEquals(SSTableFormat.current().getLatestVersion(), descriptor.version);
    }
}
