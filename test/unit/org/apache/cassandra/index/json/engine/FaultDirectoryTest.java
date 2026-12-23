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

package org.apache.cassandra.index.json.engine;

import java.io.IOException;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.index.json.fault.CrashKind;
import org.apache.cassandra.index.json.fault.DiskImage;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.index.json.fault.FaultyFileSystem;
import org.apache.cassandra.index.json.fault.FileDamage;
import org.apache.cassandra.index.json.fault.FileFaults;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class FaultDirectoryTest
{
    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    @Rule
    public FaultRule faultRule = new FaultRule();

    private final FileFaults faults = new FileFaults();
    private FaultyFileSystem disk;
    private Path path;
    private FaultDirectory directory;

    @Before
    public void openDirectory() throws IOException
    {
        disk = FaultyFileSystem.create(FileSystems.getDefault(), faults);
        path = disk.getPath(folder.getRoot().toPath().toRealPath().toString());
        directory = new FaultDirectory(path);
    }

    @Test
    public void testFailedWrite() throws IOException
    {
        try (IndexWriter writer = writer())
        {
            add(writer, "1");
            writer.commit();
            add(writer, "2");
            try (Fault fault = faults.failWrites(name -> name.endsWith(".cfs")))
            {
                assertThatThrownBy(writer::commit).isInstanceOf(IOException.class).hasMessage("Input/output error");
                assertThat(fault.hits()).isGreaterThan(0);
            }
            assertThat(writer.isOpen()).isFalse();
        }
        assertDocuments(1);
    }

    @Test
    public void testFailedSync() throws IOException
    {
        try (IndexWriter writer = writer())
        {
            add(writer, "1");
            writer.commit();
            add(writer, "2");
            try (Fault fault = faults.failSyncs(name -> name.contains("/_1.")))
            {
                assertThatThrownBy(writer::commit).isInstanceOf(IOException.class).hasMessage("Input/output error");
                assertThat(fault.hits()).isEqualTo(1);
            }
            assertDocuments(1);
            // the writer thinks that the documents of its first segment are durable once a commit succeeds
            writer.commit();
            assertDocuments(2);
            DiskImage image = disk.crash(CrashKind.MACHINE, path);
            writer.close();
            image.restore();
        }
        assertThatThrownBy(() -> assertDocuments(2)).isInstanceOf(IOException.class);
    }

    @Test
    public void testFailedSyncOfTheDirectory() throws IOException
    {
        write("a");
        directory.rename("a", "b");
        try (Fault fault = faults.failSyncs(path.toString()::equals))
        {
            assertThatThrownBy(directory::syncMetaData).isInstanceOf(IOException.class).hasMessage("Input/output error");
            assertThat(fault.hits()).isEqualTo(1);
        }
        assertThat(disk.unsynced(path)).contains("rename " + path + "/a to " + path + "/b");
    }

    @Test
    public void testFullDisk() throws IOException
    {
        IndexOutput output = directory.createOutput("file", IOContext.DEFAULT);
        try (Fault fault = faults.fillDisk(name -> name.endsWith("/file"), 5))
        {
            output.writeBytes(new byte[8], 8);
            // the output has a buffer
            assertThatThrownBy(output::close).isInstanceOf(IOException.class).hasMessage("No space left on device");
            assertThat(fault.hits()).isGreaterThan(0);
        }
        assertThat(directory.fileLength("file")).isEqualTo(5);
    }

    @Test
    public void testStuckDisk() throws Exception
    {
        try (IndexWriter writer = writer())
        {
            add(writer, "1");
            CompletableFuture<Void> commit;
            try (Fault fault = faults.blockDisk(name -> true))
            {
                commit = CompletableFuture.runAsync(() -> {
                    try
                    {
                        writer.commit();
                    }
                    catch (IOException e)
                    {
                        throw new AssertionError(e);
                    }
                });
                fault.awaitHit();
                assertThat(commit).isNotDone();
            }
            commit.get(1, TimeUnit.MINUTES);
        }
        assertDocuments(1);

        CompletableFuture<Void> open;
        try (Fault fault = faults.blockDisk(name -> name.endsWith(".cfs")))
        {
            open = CompletableFuture.runAsync(() -> {
                try
                {
                    assertDocuments(1);
                }
                catch (IOException e)
                {
                    throw new AssertionError(e);
                }
            });
            fault.awaitHit();
            assertThat(open).isNotDone();
        }
        open.get(1, TimeUnit.MINUTES);
    }

    @Test
    public void testDamagedFile() throws IOException
    {
        try (IndexWriter writer = writer())
        {
            add(writer, "1");
        }
        Path commit = path.resolve("segments_1");
        FileDamage.flip(commit, 20, 1);
        assertThatThrownBy(() -> DirectoryReader.open(directory)).isInstanceOf(CorruptIndexException.class);
        FileDamage.flip(commit, 20, 1);
        assertDocuments(1);
    }

    @Test
    public void testMachineCrashDropsWhatWasNotSynced() throws IOException
    {
        crashAfterFlush(CrashKind.MACHINE);
        assertThat(directory.listAll()).doesNotContain("_1.cfs");
    }

    @Test
    public void testProcessCrashKeepsWhatWasWritten() throws IOException
    {
        crashAfterFlush(CrashKind.PROCESS);
        assertThat(directory.listAll()).contains("_1.cfs");
    }

    private void crashAfterFlush(CrashKind kind) throws IOException
    {
        IndexWriter writer = writer();
        add(writer, "1");
        writer.commit();
        assertThat(disk.unsynced(path)).noneMatch(change -> change.contains("_0."));
        add(writer, "2");
        writer.flush();
        assertThat(disk.unsynced(path)).contains("create " + path + "/_1.cfs", "write " + path + "/_1.cfs");

        DiskImage image = disk.crash(kind, path);
        // what the writer does until it is closed is undone
        writer.close();
        directory.close();
        image.restore();

        directory = new FaultDirectory(path);
        assertDocuments(1);
    }

    @Test
    public void testMachineCrashAfterASyncInSteps() throws IOException
    {
        byte[] step = new byte[100_000];
        try (IndexOutput output = directory.createOutput("file", IOContext.DEFAULT))
        {
            output.writeBytes(step, step.length);
            directory.sync(Collections.singleton("file"));
            directory.syncMetaData();
            long synced = directory.fileLength("file");
            output.writeBytes(step, step.length);
            assertThat(disk.unsynced(path)).containsExactly("write " + path + "/file");
            DiskImage image = disk.crash(CrashKind.MACHINE, path);
            output.close();
            image.restore();
            // a part of the synced step may still have been in the buffer of the output
            assertThat(directory.fileLength("file")).isEqualTo(synced).isLessThanOrEqualTo(step.length);
        }
    }

    @Test
    public void testProcessCrashLosesTheBufferOfTheOutput() throws IOException
    {
        try (IndexOutput output = directory.createOutput("file", IOContext.DEFAULT))
        {
            output.writeInt(1);
            DiskImage image = disk.crash(CrashKind.PROCESS, path);
            output.close();
            assertThat(directory.fileLength("file")).isEqualTo(4);
            image.restore();
            assertThat(directory.fileLength("file")).isEqualTo(0);
        }
    }

    @Test
    public void testMachineCrashUndoesRenames() throws IOException
    {
        write("a", 1);
        write("b", 2);
        directory.sync(Arrays.asList("a", "b"));
        directory.syncMetaData();
        directory.rename("a", "c");
        directory.rename("b", "a");
        DiskImage image = disk.crash(CrashKind.MACHINE, path);
        directory.syncMetaData();
        disk.crash(CrashKind.MACHINE, path).restore();
        assertThat(directory.listAll()).containsExactly("a", "c");
        assertValue("a", 2);
        image.restore();
        assertThat(directory.listAll()).containsExactly("a", "b");
        assertValue("a", 1);
    }

    @Test
    public void testCrashOfTheParentCoversTheDirectory() throws IOException
    {
        Path node = Files.createDirectory(path.resolve("node"));
        try (Directory index = new FaultDirectory(node.resolve("index")))
        {
            index.createOutput("a", IOContext.DEFAULT).close();
            index.syncMetaData();
            index.createOutput("b", IOContext.DEFAULT).close();
            disk.crash(CrashKind.MACHINE, path).restore();
            assertThat(index.listAll()).containsExactly("a");
        }
    }

    @Test
    public void testRealPathIsRefused()
    {
        assertThatThrownBy(() -> new FaultDirectory(folder.getRoot().toPath())).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testFilesAreMapped() throws IOException
    {
        write("a");
        try (IndexInput input = directory.openInput("a", IOContext.DEFAULT))
        {
            assertThat(input.getClass().getName()).containsAnyOf("MemorySegmentIndexInput", "ByteBufferIndexInput");
            assertThat(input.readInt()).isEqualTo(1);
        }
    }

    private void write(String name) throws IOException
    {
        write(name, 1);
    }

    private void write(String name, int value) throws IOException
    {
        try (IndexOutput output = directory.createOutput(name, IOContext.DEFAULT))
        {
            output.writeInt(value);
        }
    }

    private void assertValue(String name, int value) throws IOException
    {
        try (IndexInput input = directory.openInput(name, IOContext.DEFAULT))
        {
            assertThat(input.readInt()).isEqualTo(value);
        }
    }

    private IndexWriter writer() throws IOException
    {
        return new IndexWriter(directory, new IndexWriterConfig());
    }

    private static void add(IndexWriter writer, String id) throws IOException
    {
        Document document = new Document();
        document.add(new StringField("id", id, Field.Store.YES));
        writer.addDocument(document);
    }

    private void assertDocuments(int expected) throws IOException
    {
        try (DirectoryReader reader = DirectoryReader.open(directory))
        {
            assertThat(reader.numDocs()).isEqualTo(expected);
        }
    }
}
