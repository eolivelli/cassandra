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
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileSystemException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Collection;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FilterDirectory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.store.OutputStreamIndexOutput;

/**
 * The files of a shard. It writes and syncs them itself, and leaves the rest to the directory that it wraps.
 * <ul>
 * <li>A file is synced once: the names of the files with nothing left to sync are kept, since a commit asks for every
 * file of every segment again.</li>
 * <li>A large file is synced in steps while it is written, whoever writes it, so that no sync takes long.</li>
 * <li>The files of a merge are synced when they are closed, on the thread of the merge, before the new segment is known
 * to anybody. A commit is left with the small files of the refreshes.</li>
 * <li>The files of another shard are linked, not copied, when they are on the same file system.</li>
 * <li>A sync of the directory that fails is an error.</li>
 * </ul>
 */
class ShardDirectory extends FilterDirectory
{
    private static final Logger logger = LoggerFactory.getLogger(ShardDirectory.class);

    /**
     * How Linux says that a file cannot have the link, which it can say of a file that could be copied. It says that
     * the devices differ also for two mounts or two quotas in one file system. In another language than English none of
     * these is known, and only files on two file systems are copied: the others fail.
     */
    private static final Set<String> NO_LINK = Set.of("Too many links",
                                                      "Invalid cross-device link",
                                                      "Operation not permitted",
                                                      "Operation not supported",
                                                      "Function not implemented");

    /** The size of the steps in which large files are synced. */
    static final long SYNC_STEP_BYTES = 64L << 20;

    private static final int BUFFER_BYTES = 8192;

    private final Path path;
    private final IoListener listener;
    private final long syncStepBytes;
    private final Set<String> synced = ConcurrentHashMap.newKeySet();
    private final AtomicLong temporaryFiles = new AtomicLong();

    /**
     * Called with the size of each write of a merge before it is made. What it throws ends the merge.
     */
    interface WriteStep
    {
        void before(long bytes) throws IOException;
    }

    /**
     * The context of the files of one merge. It reaches this directory through those that the writer puts around it.
     */
    static final class MergeContext extends IOContext
    {
        private final WriteStep beforeWrite;

        MergeContext(IOContext context, WriteStep beforeWrite)
        {
            super(context.mergeInfo);
            this.beforeWrite = beforeWrite;
        }
    }

    /**
     * @param in a directory on the same path
     * @param path of the shard, as its caller has given it
     */
    ShardDirectory(Directory in, Path path, IoListener listener, long syncStepBytes)
    {
        super(in);
        this.path = path;
        this.listener = listener;
        this.syncStepBytes = syncStepBytes;
    }

    Path path()
    {
        return path;
    }

    /**
     * @param names files that are durable already
     */
    void addSynced(Collection<String> names)
    {
        synced.addAll(names);
    }

    @Override
    public IndexOutput createOutput(String name, IOContext context) throws IOException
    {
        ensureOpen();
        synced.remove(name);
        return output(name, context, context.context == IOContext.Context.MERGE);
    }

    @Override
    public IndexOutput createTempOutput(String prefix, String suffix, IOContext context) throws IOException
    {
        ensureOpen();
        while (true)
        {
            String name = getTempFileName(prefix, suffix, temporaryFiles.getAndIncrement());
            try
            {
                return output(name, context, false);
            }
            catch (FileAlreadyExistsException e)
            {
                // left by a crash: the next name is tried
            }
        }
    }

    private IndexOutput output(String name, IOContext context, boolean syncedAtEnd) throws IOException
    {
        Path file = path.resolve(name);
        WriteStep beforeWrite = context instanceof MergeContext ? ((MergeContext) context).beforeWrite : null;
        FileChannel channel = FileChannel.open(file, StandardOpenOption.WRITE, StandardOpenOption.CREATE_NEW);
        return new OutputStreamIndexOutput(file.toString(), name, new Output(name, channel, syncedAtEnd, beforeWrite),
                                           BUFFER_BYTES);
    }

    @Override
    public void sync(Collection<String> names) throws IOException
    {
        ensureOpen();
        for (String name : names)
        {
            if (synced.contains(name))
                continue;
            force(path.resolve(name), StandardOpenOption.WRITE);
            synced.add(name);
        }
    }

    @Override
    public void syncMetaData() throws IOException
    {
        ensureOpen();
        force(path, StandardOpenOption.READ);
    }

    private void force(Path file, OpenOption option) throws IOException
    {
        try (FileChannel channel = FileChannel.open(file, option))
        {
            channel.force(true);
        }
        listener.onCompletedIo(path);
    }

    /**
     * Creates a directory, and those above it that are missing, and makes their names durable. The name of the
     * directory is made durable also when it exists. The names of parents that exist are taken for durable, and the
     * {@link IoListener} is not told: there is no shard yet.
     */
    static void createDirectories(Path directory) throws IOException
    {
        Path absolute = directory.toAbsolutePath();
        Path parent = absolute.getParent();
        if (!Files.isDirectory(absolute))
        {
            if (!Files.isDirectory(parent))
                createDirectories(parent);
            try
            {
                Files.createDirectory(absolute);
            }
            catch (FileAlreadyExistsException e)
            {
                // by another thread
                if (!Files.isDirectory(absolute))
                    throw e;
            }
        }
        try (FileChannel channel = FileChannel.open(parent, StandardOpenOption.READ))
        {
            channel.force(true);
        }
    }

    @Override
    public void rename(String source, String destination) throws IOException
    {
        in.rename(source, destination);
        if (synced.remove(source))
            synced.add(destination);
        else
            synced.remove(destination);
    }

    @Override
    public void deleteFile(String name) throws IOException
    {
        synced.remove(name);
        in.deleteFile(name);
    }

    @Override
    public void copyFrom(Directory from, String source, String destination, IOContext context) throws IOException
    {
        ensureOpen();
        if (from instanceof ShardDirectory && link((ShardDirectory) from, source, destination))
            return;
        super.copyFrom(from, source, destination, context);
    }

    private boolean link(ShardDirectory from, String source, String destination) throws IOException
    {
        Path existing = from.path.resolve(source);
        try
        {
            createLink(path.resolve(destination), existing);
        }
        catch (NoSuchFileException | FileAlreadyExistsException e)
        {
            throw e;
        }
        catch (UnsupportedOperationException e)
        {
            logCopy(existing, e);
            return false;
        }
        catch (FileSystemException e)
        {
            if (!NO_LINK.contains(e.getReason()) && Files.getFileStore(existing).equals(Files.getFileStore(path)))
                throw e;
            logCopy(existing, e);
            return false;
        }
        if (from.synced.contains(source))
            synced.add(destination);
        listener.onCompletedIo(path);
        return true;
    }

    /**
     * The tests replace it.
     */
    void createLink(Path link, Path existing) throws IOException
    {
        Files.createLink(link, existing);
    }

    private void logCopy(Path existing, Exception e)
    {
        NoSpamLogger.log(logger, NoSpamLogger.Level.WARN, 1, TimeUnit.MINUTES,
                         "Copying the files of {} to {}, which takes time and space: they cannot be linked",
                         existing.getParent(), path, e);
    }

    private final class Output extends OutputStream
    {
        private final String name;
        private final FileChannel channel;
        private final boolean syncedAtEnd;
        private final WriteStep beforeWrite;
        private long unsyncedBytes;
        private boolean failed;

        private Output(String name, FileChannel channel, boolean syncedAtEnd, WriteStep beforeWrite)
        {
            this.name = name;
            this.channel = channel;
            this.syncedAtEnd = syncedAtEnd;
            this.beforeWrite = beforeWrite;
        }

        @Override
        public void write(int value) throws IOException
        {
            write(new byte[]{ (byte) value }, 0, 1);
        }

        @Override
        public void write(byte[] bytes, int offset, int length) throws IOException
        {
            boolean written = false;
            try
            {
                for (int done = 0; done < length; done += BUFFER_BYTES)
                    writeStep(ByteBuffer.wrap(bytes, offset + done, Math.min(BUFFER_BYTES, length - done)));
                written = true;
            }
            finally
            {
                failed |= !written;
            }
        }

        private void writeStep(ByteBuffer buffer) throws IOException
        {
            int length = buffer.remaining();
            if (beforeWrite != null)
                beforeWrite.before(length);
            while (buffer.hasRemaining())
                channel.write(buffer);
            listener.onCompletedIo(path);
            unsyncedBytes += length;
            if (unsyncedBytes >= syncStepBytes)
                force();
        }

        private void force() throws IOException
        {
            channel.force(true);
            unsyncedBytes = 0;
            listener.onCompletedIo(path);
        }

        @Override
        public void close() throws IOException
        {
            if (!channel.isOpen())
                return;
            try (FileChannel ignored = channel)
            {
                if (failed || !syncedAtEnd)
                    return;
                force();
            }
            synced.add(name);
        }
    }
}
