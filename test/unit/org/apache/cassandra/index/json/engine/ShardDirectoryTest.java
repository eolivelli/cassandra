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
import java.nio.file.FileSystemException;
import java.nio.file.FileSystems;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import com.google.common.base.Throwables;

import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.index.json.fault.CrashKind;
import org.apache.cassandra.index.json.fault.DiskImage;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.index.json.fault.FaultyFileSystem;
import org.apache.cassandra.index.json.fault.FileFaults;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.store.MMapDirectory;
import org.apache.lucene.store.MergeInfo;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class ShardDirectoryTest
{
    private static final int STEP = 32 << 10;
    private static final int WRITE = 8 << 10;

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    @Rule
    public FaultRule faultRule = new FaultRule();

    private final FileFaults faults = new FileFaults();
    private final AtomicInteger completedIo = new AtomicInteger();
    private FaultyFileSystem disk;
    private Path root;
    private ShardDirectory directory;

    @Before
    public void openDirectory() throws IOException
    {
        disk = FaultyFileSystem.create(FileSystems.getDefault(), faults);
        root = disk.getPath(folder.getRoot().toPath().toRealPath().toString());
        directory = open("shard");
    }

    @After
    public void closeDirectory() throws IOException
    {
        directory.close();
    }

    private ShardDirectory open(String name) throws IOException
    {
        Path path = root.resolve(name);
        ShardDirectory.createDirectories(path);
        return new ShardDirectory(new FaultDirectory(path), path, ignored -> completedIo.incrementAndGet(), STEP);
    }

    private static void write(ShardDirectory directory, String name, IOContext context, int length) throws IOException
    {
        try (IndexOutput output = directory.createOutput(name, context))
        {
            output.writeBytes(new byte[length], length);
        }
    }

    private static IOContext merge()
    {
        return new IOContext(new MergeInfo(1, 1, false, -1));
    }

    private int syncsOf(IOContext context, int length) throws IOException
    {
        completedIo.set(0);
        write(directory, "file", context, length);
        directory.deleteFile("file");
        return completedIo.get() - (length + WRITE - 1) / WRITE;
    }

    @Test
    public void testLargeFilesAreSyncedInSteps() throws IOException
    {
        assertThat(syncsOf(IOContext.DEFAULT, STEP - 1)).isZero();
        assertThat(syncsOf(IOContext.DEFAULT, 10 * STEP)).isEqualTo(10);
        assertThat(syncsOf(IOContext.DEFAULT, 10 * STEP + 1)).isEqualTo(10);
        assertThat(syncsOf(merge(), 1)).isEqualTo(1);
        assertThat(syncsOf(merge(), 2 * STEP + 1)).isEqualTo(3);
    }

    @Test
    public void testStepsAreDurable() throws IOException
    {
        try (IndexOutput output = directory.createOutput("file", IOContext.DEFAULT))
        {
            directory.syncMetaData();
            output.writeBytes(new byte[3 * STEP + WRITE], 3 * STEP + WRITE);
            DiskImage image = disk.crash(CrashKind.MACHINE, root);
            output.close();
            image.restore();
        }
        assertThat(directory.fileLength("file")).isEqualTo(3 * STEP);
    }

    @Test
    public void testFileIsSyncedOnce() throws IOException
    {
        write(directory, "written", IOContext.DEFAULT, 10);
        write(directory, "merged", merge(), 10);
        directory.sync(List.of("written"));
        directory.rename("written", "renamed");
        try (Fault syncs = faults.failSyncs(name -> true).mayBeMissed())
        {
            directory.sync(List.of("renamed", "merged"));
            assertThat(syncs.hits()).isZero();
        }

        // a new file with the name of one that was synced
        directory.deleteFile("renamed");
        write(directory, "renamed", IOContext.DEFAULT, 10);
        try (Fault ignored = faults.failSyncs(name -> name.endsWith("/renamed")))
        {
            assertThatThrownBy(() -> directory.sync(List.of("renamed"))).isInstanceOf(IOException.class);
        }
        // what has failed is not taken for synced
        try (Fault ignored = faults.failSyncs(name -> name.endsWith("/renamed")))
        {
            assertThatThrownBy(() -> directory.sync(List.of("renamed"))).isInstanceOf(IOException.class);
        }
    }

    @Test
    public void testLinkIsSyncedAsItsSource() throws IOException
    {
        try (ShardDirectory other = open("other"))
        {
            write(other, "synced", merge(), 10);
            write(other, "unsynced", IOContext.DEFAULT, 10);
            directory.copyFrom(other, "synced", "a", IOContext.DEFAULT);
            directory.copyFrom(other, "unsynced", "b", IOContext.DEFAULT);
        }
        try (Fault syncs = faults.failSyncs(name -> true).mayBeMissed())
        {
            directory.sync(List.of("a"));
            assertThat(syncs.hits()).isZero();
            assertThatThrownBy(() -> directory.sync(List.of("b"))).isInstanceOf(IOException.class);
        }
        try (IndexInput input = directory.openInput("a", IOContext.DEFAULT))
        {
            assertThat(input.length()).isEqualTo(10);
        }
    }

    /** A directory that cannot link the files of others. */
    private ShardDirectory withoutLinks(String name, Exception reason) throws IOException
    {
        Path path = folder.getRoot().toPath().resolve(name);
        ShardDirectory.createDirectories(path);
        return new ShardDirectory(new MMapDirectory(path), path, ignored -> {}, STEP)
        {
            @Override
            void createLink(Path link, Path existing) throws IOException
            {
                Throwables.throwIfInstanceOf(reason, IOException.class);
                Throwables.throwIfUnchecked(reason);
            }
        };
    }

    @Test
    public void testFileThatCannotBeLinkedIsCopied() throws IOException
    {
        try (ShardDirectory source = withoutLinks("source", null))
        {
            write(source, "file", merge(), 10);
            List<Exception> reasons = List.of(new UnsupportedOperationException(),
                                              new FileSystemException("b", "a", "Too many links"),
                                              new FileSystemException("b", "a", "Operation not permitted"),
                                              new FileSystemException("b", "a", "Invalid cross-device link"));
            for (int i = 0; i < reasons.size(); i++)
            {
                try (ShardDirectory target = withoutLinks("target" + i, reasons.get(i)))
                {
                    target.copyFrom(source, "file", "copy", IOContext.DEFAULT);
                    assertThat(target.fileLength("copy")).isEqualTo(10);
                }
            }
            // copying would not help
            for (String reason : List.of("Input/output error", "No space left on device"))
            {
                FileSystemException failure = new FileSystemException("b", "a", reason);
                try (ShardDirectory target = withoutLinks("full", failure))
                {
                    assertThatThrownBy(() -> target.copyFrom(source, "file", "copy", IOContext.DEFAULT))
                    .isSameAs(failure);
                    assertThat(target.listAll()).isEmpty();
                }
            }
        }
    }

    @Test
    public void testCreatedDirectoriesAreDurable() throws IOException
    {
        Path path = root.resolve("a").resolve("b");
        ShardDirectory.createDirectories(path);
        disk.crash(CrashKind.MACHINE, root).restore();
        assertThat(path).isDirectory();
    }
}
