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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileSystem;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;

import org.apache.cassandra.io.util.FileSystems;

import static java.nio.file.StandardCopyOption.REPLACE_EXISTING;
import static java.nio.file.StandardOpenOption.APPEND;
import static java.nio.file.StandardOpenOption.CREATE;
import static java.nio.file.StandardOpenOption.DSYNC;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.SYNC;
import static java.nio.file.StandardOpenOption.WRITE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class FaultyFileSystemTest
{
    @Rule
    public FaultRule faultRule = new FaultRule();

    private final FileFaults faults = new FileFaults();
    private FaultyFileSystem disk;
    private Path root;
    private Path file;

    @Before
    public void createDisk() throws IOException
    {
        disk = FaultyFileSystem.create(FileSystems.jimfs(), faults);
        root = Files.createDirectory(disk.getPath("/node"));
        syncDirectory(disk.getPath("/"));
        file = root.resolve("file");
    }

    @After
    public void closeDisk() throws IOException
    {
        disk.close();
    }

    @Test
    public void testFailedWrite() throws IOException
    {
        try (FileChannel channel = open(file); FileChannel other = open(root.resolve("other")))
        {
            write(channel, "a");
            try (Fault fault = faults.failWrites(name -> name.equals("/node/file")))
            {
                assertThatThrownBy(() -> write(channel, "b")).isInstanceOf(IOException.class).hasMessage("Input/output error");
                assertThat(fault.hits()).isEqualTo(1);
                write(other, "c");
            }
            write(channel, "d");
        }
        assertContent(file, "ad");
        assertContent(root.resolve("other"), "c");
    }

    @Test
    public void testFailedSyncMakesNothingDurable() throws IOException
    {
        try (FileChannel channel = open(file))
        {
            write(channel, "a");
            channel.force(true);
            syncDirectory(root);
            write(channel, "b");
            try (Fault fault = faults.failSyncs(name -> true))
            {
                assertThatThrownBy(() -> channel.force(true)).isInstanceOf(IOException.class).hasMessage("Input/output error");
                assertThat(fault.hits()).isEqualTo(1);
            }
            crash(CrashKind.MACHINE);
        }
        assertContent(file, "a");
    }

    @Test
    public void testFullDisk() throws IOException
    {
        try (FileChannel channel = open(file))
        {
            try (Fault fault = faults.fillDisk(name -> true, 5))
            {
                write(channel, "abc");
                assertThatThrownBy(() -> write(channel, "def")).isInstanceOf(IOException.class).hasMessage("No space left on device");
                assertThat(fault.hits()).isEqualTo(1);
                assertContent(file, "abcde");
            }
            write(channel, "g");
        }
        assertContent(file, "abcdeg");
    }

    @Test
    public void testFullDiskCoversCopiesAndGetsSpaceBack() throws IOException
    {
        writeSynced(root.resolve("spare"), "1234");
        writeSynced(file, "abc");
        try (Fault fault = faults.fillDisk(name -> true, 2))
        {
            assertThat(Files.getFileStore(file).getUsableSpace()).isEqualTo(2);
            assertThatThrownBy(() -> Files.copy(file, root.resolve("copy"))).isInstanceOf(IOException.class)
                                                                           .hasMessage("No space left on device");
            assertThat(fault.hits()).isEqualTo(1);
            assertThat(root.resolve("copy")).doesNotExist();
            Files.delete(root.resolve("spare"));
            Files.copy(file, root.resolve("copy"));
            try (FileChannel channel = open(file))
            {
                // an overwrite needs no space
                write(channel, "xyz");
                channel.truncate(2);
                assertThat(Files.getFileStore(file).getUsableSpace()).isEqualTo(4);
            }
        }
    }

    @Test
    public void testStuckDisk() throws Exception
    {
        Path other = root.resolve("other");
        Files.write(other, bytes("a").array());
        try (FileChannel channel = open(file))
        {
            write(channel, "abc");
            assertBlocked(() -> write(channel, "d"));
            assertBlocked(() -> channel.force(true));
            assertBlocked(() -> channel.truncate(4));
            assertBlocked(() -> channel.read(ByteBuffer.allocate(1), 0));
        }
        assertBlocked(() -> open(file).close());
        assertBlocked(() -> list());
        assertBlocked(() -> syncDirectory(root));
        assertBlocked(() -> Files.createDirectory(root.resolve("directory")));
        assertBlocked(() -> Files.copy(other, root.resolve("copy")));
        assertBlocked(() -> Files.move(other, root.resolve("moved")));
        assertBlocked(() -> Files.delete(root.resolve("moved")));
        assertThat(list()).containsExactly("copy", "directory", "file");
        assertContent(file, "abcd");
    }

    private interface Operation
    {
        void run() throws IOException;
    }

    private void assertBlocked(Operation operation) throws Exception
    {
        CompletableFuture<Void> thread;
        try (Fault fault = faults.blockDisk(name -> true))
        {
            thread = CompletableFuture.runAsync(() -> {
                try
                {
                    operation.run();
                }
                catch (IOException e)
                {
                    throw new UncheckedIOException(e);
                }
            });
            fault.awaitHit();
            assertThat(thread).isNotDone();
        }
        thread.get(1, TimeUnit.MINUTES);
    }

    @Test
    public void testProcessCrashKeepsWhatWasWritten() throws IOException
    {
        try (FileChannel channel = open(file))
        {
            write(channel, "abc");
            channel.force(true);
            write(channel, "def");
            channel.write(bytes("X"), 0);
            DiskImage image = disk.crash(CrashKind.PROCESS, root);
            // what the process does after the crash is undone
            write(channel, "ghi");
            channel.force(true);
            Files.write(root.resolve("late"), new byte[]{ 1 });
            image.restore();
        }
        assertContent(file, "Xbcdef");
        assertThat(root.resolve("late")).doesNotExist();
    }

    @Test
    public void testMachineCrashDropsWhatWasNotSynced() throws IOException
    {
        try (FileChannel channel = open(file))
        {
            write(channel, "abcdef");
            channel.force(true);
            syncDirectory(root);
            channel.write(bytes("XX"), 1);
            channel.write(bytes("YYY"), 2);
            channel.truncate(3);
            channel.write(bytes("ZZZZZZ"), 3);
            Files.write(root.resolve("never synced"), new byte[]{ 1 });
            assertContent(file, "aXYZZZZZZ");
            crash(CrashKind.MACHINE);
        }
        assertContent(file, "abcdef");
        assertThat(root.resolve("never synced")).doesNotExist();
    }

    @Test
    public void testMachineCrashAfterRewrite() throws IOException
    {
        Files.write(file, bytes("old").array());
        try (FileChannel channel = open(file))
        {
            channel.force(true);
        }
        syncDirectory(root);
        Files.write(file, bytes("replaced").array());
        crash(CrashKind.MACHINE);
        assertContent(file, "old");
    }

    @Test
    public void testMachineCrashAfterAppend() throws IOException
    {
        Files.write(file, bytes("abc").array());
        try (FileChannel channel = FileChannel.open(file, READ))
        {
            channel.force(true);
        }
        syncDirectory(root);
        Files.write(file, bytes("def").array(), APPEND);
        crash(CrashKind.MACHINE);
        assertContent(file, "abc");
    }

    @Test
    public void testMachineCrashFollowsNames() throws IOException
    {
        Path directory = Files.createDirectory(root.resolve("directory"));
        Path moved = root.resolve("moved");
        Path link = root.resolve("link");
        try (FileChannel channel = open(directory.resolve("a")))
        {
            write(channel, "a");
            channel.force(true);
            Files.createLink(link, directory.resolve("a"));
            Files.move(directory, moved);
            write(channel, "b");
            Files.delete(moved.resolve("a"));
            channel.write(bytes("X"), 0);
            assertContent(link, "Xb");
            Files.write(root.resolve("unsynced"), new byte[]{ 1 });
            Files.move(root.resolve("unsynced"), moved.resolve("unsynced"));
            syncDirectory(root);
            syncDirectory(moved);
            crash(CrashKind.MACHINE);
        }
        assertContent(link, "a");
        assertThat(directory).doesNotExist();
        assertThat(moved.resolve("a")).doesNotExist();
        // the name is durable, the content is not
        assertContent(moved.resolve("unsynced"), "");
    }

    @Test
    public void testNamesNeedASyncOfTheDirectory() throws IOException
    {
        for (String name : new String[]{ "kept", "renamed", "replaced", "deleted" })
            writeSynced(root.resolve(name), name);
        syncDirectory(root);
        assertThat(disk.unsynced(root)).isEmpty();

        writeSynced(root.resolve("created"), "created");
        Files.move(root.resolve("renamed"), root.resolve("new name"));
        writeSynced(root.resolve("temporary"), "new content");
        Files.move(root.resolve("temporary"), root.resolve("replaced"), REPLACE_EXISTING);
        Files.delete(root.resolve("deleted"));
        Path directory = Files.createDirectory(root.resolve("directory"));
        Files.write(directory.resolve("file"), bytes("a").array());
        assertThat(disk.unsynced(root)).containsExactly("write /node/directory/file",
                                                        "create /node/created",
                                                        "rename /node/renamed to /node/new name",
                                                        "create /node/temporary",
                                                        "rename /node/temporary to /node/replaced",
                                                        "delete /node/deleted",
                                                        "create /node/directory",
                                                        "create /node/directory/file");

        DiskImage unsynced = disk.crash(CrashKind.MACHINE, root);
        syncDirectory(root);
        DiskImage synced = disk.crash(CrashKind.MACHINE, root);

        unsynced.restore();
        assertThat(list()).containsExactly("deleted", "kept", "renamed", "replaced");
        assertContent(root.resolve("replaced"), "replaced");
        assertContent(root.resolve("deleted"), "deleted");
        assertThat(disk.unsynced(root)).isEmpty();

        synced.restore();
        assertThat(list()).containsExactly("created", "directory", "kept", "new name", "replaced");
        assertContent(root.resolve("replaced"), "new content");
        assertThat(directory).isEmptyDirectory();
    }

    @Test
    public void testNamesAcrossRenames() throws IOException
    {
        writeSynced(root.resolve("b"), "old b");
        syncDirectory(root);

        // a chain, whose last name is deleted
        writeSynced(root.resolve("a"), "a");
        Files.move(root.resolve("a"), root.resolve("a1"));
        Files.move(root.resolve("a1"), root.resolve("a2"));
        Files.delete(root.resolve("a2"));
        // another file takes the name of a renamed one
        Files.move(root.resolve("b"), root.resolve("b1"));
        Files.write(root.resolve("b"), bytes("new b").array());
        Files.move(root.resolve("b"), root.resolve("b"));
        DiskImage image = disk.crash(CrashKind.MACHINE, root);
        syncDirectory(root);
        crash(CrashKind.MACHINE);
        assertThat(list()).containsExactly("b", "b1");
        assertContent(root.resolve("b1"), "old b");
        assertContent(root.resolve("b"), "");

        image.restore();
        assertThat(list()).containsExactly("b");
        assertContent(root.resolve("b"), "old b");
    }

    @Test
    public void testDataOfAFailedSyncIsLostForGood() throws IOException
    {
        Path other = root.resolve("other");
        try (FileChannel channel = open(file))
        {
            write(channel, "a");
            channel.force(true);
            write(channel, "b");
            try (Fault fault = faults.failSyncs(name -> true))
            {
                assertThatThrownBy(() -> channel.force(true)).isInstanceOf(IOException.class);
            }
            channel.force(true);
            writeSynced(other, "ab");
            syncDirectory(root);
            assertContent(file, "ab");
            crash(CrashKind.MACHINE);
        }
        assertContent(file, "a\0");
        assertContent(other, "ab");
    }

    @Test
    public void testMachineCrashAfterProcessCrash() throws IOException
    {
        try (FileChannel channel = open(file))
        {
            write(channel, "a");
            channel.force(true);
            syncDirectory(root);
            write(channel, "b");
            Files.write(root.resolve("other"), bytes("c").array());
            crash(CrashKind.PROCESS);
        }
        assertContent(file, "ab");
        assertContent(root.resolve("other"), "c");
        crash(CrashKind.MACHINE);
        assertContent(file, "a");
        assertThat(list()).containsExactly("file");
    }

    @Test
    public void testTornCrash() throws IOException
    {
        FileSystem real = FileSystems.jimfs();
        Set<String> contents = new TreeSet<>();
        for (int seed = 0; seed < 200; seed++)
        {
            Path path = Files.createDirectory(real.getPath("/" + seed)).resolve("file");
            Files.write(path, bytes("ab").array());
            Files.setLastModifiedTime(path, FileTime.fromMillis(0));
            FaultyFileSystem torn = FaultyFileSystem.create(real, faults);
            Path tornFile = torn.getPath(path.toString());
            try (FileChannel channel = FileChannel.open(tornFile, WRITE))
            {
                channel.write(bytes("cd"), 2);
                channel.write(bytes("ef"), 4);
                DiskImage image = torn.tornCrash(tornFile.getParent(), seed);
                DiskImage same = torn.tornCrash(tornFile.getParent(), seed);
                image.restore();
                String content = content(path);
                contents.add(content.replace('\0', '0'));
                same.restore();
                assertContent(path, content);
            }
        }
        // everything lost, one write or the other, a cut one, one replaced by zeros
        assertThat(contents).contains("ab", "abcd", "abcdef", "ab00ef", "abc", "abcde", "abcd00", "ab00");
        assertThat(contents).allMatch(content -> content.matches("ab([c0]([d0]([e0][f0]?)?)?)?"));
    }

    @Test
    public void testTornCrashKeepsTheFirstNames() throws IOException
    {
        Set<String> names = new TreeSet<>();
        FileSystem real = FileSystems.jimfs();
        for (int seed = 0; seed < 50; seed++)
        {
            Files.createDirectory(real.getPath("/" + seed));
            Path directory = FaultyFileSystem.create(real, faults).getPath("/" + seed);
            writeSynced(directory.resolve("a"), "a");
            Files.move(directory.resolve("a"), directory.resolve("b"));
            ((FaultyFileSystem) directory.getFileSystem()).tornCrash(directory, seed).restore();
            names.add(String.join(",", list(directory)));
        }
        assertThat(names).containsExactly("", "a", "b");
    }

    @Test
    public void testChangesOutsideTheFileSystemAreRefused() throws IOException
    {
        FileSystem real = FileSystems.jimfs();
        Files.write(Files.createDirectory(real.getPath("/node")).resolve("earlier"), bytes("a").array());
        Files.setLastModifiedTime(real.getPath("/node/earlier"), FileTime.fromMillis(0));
        FaultyFileSystem later = FaultyFileSystem.create(real, faults);
        Path directory = later.getPath("/node");
        writeSynced(directory.resolve("inside"), "a");
        for (CrashKind kind : CrashKind.values())
            later.crash(kind, directory);

        Files.write(real.getPath("/node/outside"), bytes("a").array());
        Files.write(real.getPath("/node/inside"), bytes("b").array(), APPEND);
        for (CrashKind kind : CrashKind.values())
            assertThatThrownBy(() -> later.crash(kind, directory)).isInstanceOf(IllegalStateException.class)
                                                                  .hasMessageContaining("/node/outside")
                                                                  .hasMessageContaining("/node/inside")
                                                                  .hasMessageNotContaining("/node/earlier");
        later.allowChangesOutside(name -> name.endsWith("side"));
        later.crash(CrashKind.MACHINE, directory);
    }

    @Test
    public void testChangesOutsideThatLookLikeOthersAreRefused() throws IOException
    {
        FileSystem real = FileSystems.jimfs();
        Files.createDirectory(real.getPath("/node"));
        FaultyFileSystem later = FaultyFileSystem.create(real, faults);
        Path directory = later.getPath("/node");
        for (String name : new String[]{ "overwritten", "hidden", "dated" })
            Files.write(directory.resolve(name), bytes("a").array());
        FileTime time = FileTime.fromMillis(System.currentTimeMillis() + 10_000);

        // a time that is set through the file system is no change
        Files.setLastModifiedTime(directory.resolve("dated"), time);
        Files.setAttribute(directory.resolve("dated"), "lastModifiedTime", time);
        later.crash(CrashKind.MACHINE, directory);

        // the same size
        for (String name : new String[]{ "overwritten", "hidden" })
        {
            Files.write(real.getPath("/node", name), bytes("b").array());
            Files.setLastModifiedTime(real.getPath("/node", name), time);
        }
        // followed by a change through the file system
        Files.write(directory.resolve("hidden"), bytes("c").array(), APPEND);
        Files.write(real.getPath("/node/opened"), bytes("a").array());
        FileChannel.open(directory.resolve("opened"), WRITE).close();
        for (CrashKind kind : CrashKind.values())
            assertThatThrownBy(() -> later.crash(kind, directory)).isInstanceOf(IllegalStateException.class)
                                                                  .hasMessageContaining("/node/overwritten")
                                                                  .hasMessageContaining("/node/hidden")
                                                                  .hasMessageContaining("/node/opened")
                                                                  .hasMessageNotContaining("/node/dated");
    }

    @Test
    public void testTruncationThatDropsNothingIsNoChangeOutside() throws IOException
    {
        Path empty = root.resolve("empty");
        writeSynced(file, "a");
        writeSynced(empty, "");
        syncDirectory(root);
        // the truncations set the time, which must differ from the one before them
        FileTime past = FileTime.fromMillis(0);
        Files.setLastModifiedTime(file, past);
        Files.setLastModifiedTime(empty, past);

        try (FileChannel channel = open(file))
        {
            channel.truncate(1);
        }
        Files.write(empty, new byte[0]);
        crash(CrashKind.MACHINE);
        assertContent(file, "a");
        assertContent(empty, "");
    }

    @Test
    public void testChangeOutsideBeforeATruncationThatDropsNothingIsRefused() throws IOException
    {
        FileSystem real = FileSystems.jimfs();
        Files.createDirectory(real.getPath("/node"));
        FaultyFileSystem later = FaultyFileSystem.create(real, faults);
        Path directory = later.getPath("/node");
        writeSynced(directory.resolve("file"), "a");
        Files.write(real.getPath("/node/file"), bytes("b").array());
        Files.setLastModifiedTime(real.getPath("/node/file"), FileTime.fromMillis(0));

        try (FileChannel channel = open(directory.resolve("file")))
        {
            channel.truncate(1);
        }
        assertThatThrownBy(() -> later.crash(CrashKind.MACHINE, directory)).isInstanceOf(IllegalStateException.class)
                                                                         .hasMessageContaining("/node/file");
    }

    @Test
    public void testLinkDoesNotChangeTheNameOfAFile() throws IOException
    {
        Path links = Files.createDirectory(root.resolve("links"));
        try (FileChannel channel = open(file))
        {
            Files.createLink(links.resolve("link"), file);
            try (Fault fault = faults.failWrites("/node/file"::equals))
            {
                assertThatThrownBy(() -> write(channel, "a")).isInstanceOf(IOException.class);
            }
            write(channel, "a");
            channel.force(true);
            try (FileChannel link = open(links.resolve("link"));
                 Fault fault = faults.failWrites("/node/links/link"::equals))
            {
                assertThatThrownBy(() -> write(link, "b")).isInstanceOf(IOException.class);
            }
            // the sync is that of the file in its own directory
            assertThat(disk.unsynced(root)).contains("create /node/links", "create /node/links/link");
        }
    }

    @Test
    public void testNoFaultHoldsTheFileSystem() throws Exception
    {
        Path source = root.resolve("source");
        Files.write(source, bytes("abc").array());
        CompletableFuture<Void> thread;
        try (FileChannel from = FileChannel.open(source, READ);
             FileChannel to = open(file);
             Fault fault = faults.blockDisk("/node/source"::equals))
        {
            thread = CompletableFuture.runAsync(() -> {
                try
                {
                    assertThat(to.transferFrom(from, 0, 10)).isEqualTo(3);
                }
                catch (IOException e)
                {
                    throw new UncheckedIOException(e);
                }
            });
            fault.awaitHit();
            CompletableFuture.supplyAsync(() -> disk.unsynced(root)).get(1, TimeUnit.MINUTES);
            fault.close();
            thread.get(1, TimeUnit.MINUTES);
        }
        assertContent(file, "abc");
    }

    @Test
    public void testDeleteIfExists() throws IOException
    {
        assertThat(Files.deleteIfExists(file)).isFalse();
        Files.write(file, bytes("a").array());
        assertThat(Files.deleteIfExists(file)).isTrue();
        assertThat(file).doesNotExist();
    }

    @Test
    public void testRealDiskCannotBeInstalled()
    {
        FaultyFileSystem real = FaultyFileSystem.create(java.nio.file.FileSystems.getDefault(), faults);
        assertThatThrownBy(real::install).isInstanceOf(IllegalStateException.class);
    }

    @Test
    public void testRestoreKeepsModificationTimes() throws IOException
    {
        writeSynced(file, "a");
        syncDirectory(root);
        FileTime synced = FileTime.fromMillis(1000);
        Files.setLastModifiedTime(file, synced);
        try (FileChannel channel = open(file))
        {
            channel.force(true);
        }
        FileTime ofRoot = FileTime.fromMillis(2000);
        Files.setLastModifiedTime(root, ofRoot);
        for (CrashKind kind : CrashKind.values())
        {
            crash(kind);
            assertThat(Files.getLastModifiedTime(file)).isEqualTo(synced);
            assertThat(Files.getLastModifiedTime(root)).isEqualTo(ofRoot);
        }
        Files.write(file, bytes("b").array());
        crash(CrashKind.MACHINE);
        assertThat(Files.getLastModifiedTime(file)).isEqualTo(synced);
    }

    @Test
    public void testWhatACrashCannotReproduceIsRefused() throws IOException
    {
        try (FileChannel channel = open(file))
        {
            write(channel, "a");
            assertThatThrownBy(() -> channel.map(FileChannel.MapMode.READ_WRITE, 0, 1)).isInstanceOf(UnsupportedOperationException.class);
            assertThat(channel.map(FileChannel.MapMode.READ_ONLY, 0, 1).get(0)).isEqualTo((byte) 'a');
        }
        assertThatThrownBy(() -> FileChannel.open(file, WRITE, SYNC)).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> FileChannel.open(file, WRITE, DSYNC)).isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    public void testFilesOfEarlierRunsAreDurable() throws IOException
    {
        FileSystem real = FileSystems.jimfs();
        Files.write(Files.createDirectory(real.getPath("/earlier")).resolve("file"), bytes("abc").array());
        Files.setLastModifiedTime(real.getPath("/earlier/file"), FileTime.fromMillis(0));
        try (FaultyFileSystem later = FaultyFileSystem.create(real, faults))
        {
            Path path = later.getPath("/earlier/file");
            Files.write(path, bytes("def").array());
            later.crash(CrashKind.MACHINE, path.getParent()).restore();
            assertContent(path, "abc");
        }
    }

    @Test
    public void testDamage() throws IOException
    {
        Files.write(file, new byte[]{ 0, 1, 2, 3 });
        FileDamage.flip(file, 1, 2);
        assertThat(Files.readAllBytes(file)).containsExactly(0, ~1, ~2, 3);
        FileDamage.truncate(file, 2);
        syncDirectory(root);
        crash(CrashKind.MACHINE);
        assertThat(Files.readAllBytes(file)).containsExactly(0, ~1);
        assertThatThrownBy(() -> FileDamage.flip(file, 1, 2)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> FileDamage.truncate(file, 2)).isInstanceOf(IllegalArgumentException.class);
    }

    private static void writeSynced(Path path, String content) throws IOException
    {
        try (FileChannel channel = open(path))
        {
            write(channel, content);
            channel.force(true);
        }
    }

    private static void syncDirectory(Path directory) throws IOException
    {
        try (FileChannel channel = FileChannel.open(directory, READ))
        {
            channel.force(true);
        }
    }

    private List<String> list() throws IOException
    {
        return list(root);
    }

    private static List<String> list(Path directory) throws IOException
    {
        try (Stream<Path> files = Files.list(directory))
        {
            return files.map(path -> path.getFileName().toString()).sorted().collect(Collectors.toList());
        }
    }

    private void crash(CrashKind kind) throws IOException
    {
        disk.crash(kind, root).restore();
    }

    private static FileChannel open(Path path) throws IOException
    {
        return FileChannel.open(path, CREATE, READ, WRITE);
    }

    private static void write(FileChannel channel, String content) throws IOException
    {
        ByteBuffer bytes = bytes(content);
        while (bytes.hasRemaining())
            channel.write(bytes);
    }

    private static ByteBuffer bytes(String content)
    {
        return ByteBuffer.wrap(content.getBytes(StandardCharsets.UTF_8));
    }

    private static void assertContent(Path path, String expected) throws IOException
    {
        assertThat(content(path)).isEqualTo(expected);
    }

    private static String content(Path path) throws IOException
    {
        return new String(Files.readAllBytes(path), StandardCharsets.UTF_8);
    }
}
