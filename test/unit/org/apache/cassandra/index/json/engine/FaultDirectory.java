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
import java.nio.channels.FileChannel;
import java.nio.file.FileSystems;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

import org.apache.lucene.store.FilterDirectory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.MMapDirectory;
import org.apache.lucene.store.NIOFSDirectory;
import org.apache.lucene.util.IOUtils;

/**
 * A Lucene directory in a {@code FaultyFileSystem} of the real disk. Everything but the content of the inputs goes
 * through that file system, so its faults apply and its crashes cover the files of Lucene like any other. The inputs are
 * those of {@code MMapDirectory} on the real path, because a forwarding {@code FileChannel} cannot be mapped as Lucene
 * does on JDK 21; a stuck disk blocks their opening, not their reads.
 * <p>
 * A directory that syncs its files in steps can wrap this one or open the files by their path in the same file system.
 * After a crash the test must close the {@code IndexWriter}, which holds the lock of the directory, before it restores
 * the image.
 */
public final class FaultDirectory extends FilterDirectory
{
    private final Path path;
    private final MMapDirectory mapped;

    /** @param path a path of a {@code FaultyFileSystem} */
    public FaultDirectory(Path path) throws IOException
    {
        super(new NIOFSDirectory(path));
        if (path.getFileSystem() == FileSystems.getDefault())
            throw new IllegalArgumentException(path + " is not in a FaultyFileSystem: no fault would apply");
        this.path = path;
        this.mapped = new MMapDirectory(path.toFile().toPath());
    }

    @Override
    public IndexInput openInput(String name, IOContext context) throws IOException
    {
        try (FileChannel opened = FileChannel.open(path.resolve(name), StandardOpenOption.READ))
        {
            return mapped.openInput(name, context);
        }
    }

    /** Unlike Lucene's, reports a failed sync as an exception with assertions enabled and without them. */
    @Override
    public void syncMetaData() throws IOException
    {
        ensureOpen();
        try (FileChannel directory = FileChannel.open(path, StandardOpenOption.READ))
        {
            directory.force(true);
        }
    }

    @Override
    public void close() throws IOException
    {
        IOUtils.close(in, mapped);
    }
}
