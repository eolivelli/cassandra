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
import java.nio.channels.FileChannel;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Predicate;

import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.filesystem.ListenableFileSystem;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.utils.DirectorySyncLibrary;
import org.apache.cassandra.utils.INativeLibrary;
import org.apache.cassandra.utils.SyncUtil;

import static org.apache.cassandra.config.CassandraRelevantProperties.CUSTOM_NATIVE_LIBRARY;
import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_CASSANDRA_SKIP_SYNC;

/**
 * A file system whose files fail as its {@link FileFaults} say, and that can tell what a crash leaves.
 * <p>
 * A unit test gives it to Cassandra with {@link #install}, a dtest by giving the cluster one of its paths as root; both
 * need the properties of {@link #properties()}. The commit log must not be memory mapped: a writable mapping is refused,
 * as its writes cannot be seen.
 * <p>
 * The creation, the rename and the deletion of a file are durable after a sync of its directory, the creation of a
 * directory after a sync of its parent or of anything below it. This is stricter than ext4 and XFS, where the sync of a
 * new file also makes its name durable.
 * <p>
 * The durable content of the files with unsynced changes, and the images of the crashes, are on the heap; a file cannot
 * exceed 2 GiB.
 */
public final class FaultyFileSystem extends ListenableFileSystem
{
    private final CrashableFileSystem crashable;

    public static FaultyFileSystem create(FileSystem real, FileFaults faults)
    {
        return new FaultyFileSystem(new CrashableFileSystem(real, faults));
    }

    private FaultyFileSystem(CrashableFileSystem crashable)
    {
        super(crashable);
        this.crashable = crashable;
        onPreMap((path, channel, mode, position, size) -> {
            if (mode == FileChannel.MapMode.READ_WRITE)
                throw new UnsupportedOperationException("The writes of a mapping cannot be seen: " + path);
        });
    }

    /**
     * Sets the properties with which Cassandra syncs its files in tests, and syncs its directories through this file
     * system. They are read when the first classes are loaded, in unit tests, and by each instance of a dtest.
     */
    public static WithProperties properties()
    {
        return new WithProperties().set(TEST_CASSANDRA_SKIP_SYNC, false)
                                   .set(CUSTOM_NATIVE_LIBRARY, DirectorySyncLibrary.class.getName());
    }

    /** Fails unless the classes of this class loader use the {@link #properties()}. */
    public static void checkProperties()
    {
        if (SyncUtil.SKIP_SYNC || !(INativeLibrary.instance instanceof DirectorySyncLibrary))
            throw new IllegalStateException("Set FaultyFileSystem.properties() before the first use of Cassandra");
    }

    /**
     * Makes it the file system of the Cassandra classes of this class loader. It must be in memory: on the real disk
     * the sstables would use the default file system, which only {@code NodeCrash.initialize} corrects, for dtests.
     *
     * @return what puts the previous one back
     */
    public Unsubscribable install()
    {
        checkProperties();
        if (crashable.getPath("").getFileSystem() == FileSystems.getDefault())
            throw new IllegalStateException("The sstables would not use this file system: it must be in memory");
        FileSystem previous = File.unsafeGetFilesystem();
        File.unsafeSetFilesystem(this);
        return () -> File.unsafeSetFilesystem(previous);
    }

    /**
     * Accepts, in a crash, that these files were changed without this file system; they are kept as they are. Each call
     * adds a filter.
     */
    public void allowChangesOutside(Predicate<String> files)
    {
        crashable.allowChangesOutside(files);
    }

    /**
     * Crashes the process or the machine that writes to a directory. It goes on running: stop it, then call
     * {@link DiskImage#restore()} and start it again.
     *
     * @return what the crash leaves of the content of the directory
     * @throws IllegalStateException when files were changed without this file system: nothing tells whether they
     * were synced. A deletion or a rename of a file that is older than this file system, and was not changed through it,
     * is not seen.
     */
    public DiskImage crash(CrashKind kind, Path directory) throws IOException
    {
        return crashable.crash(kind, unwrap(directory));
    }

    /**
     * A machine crash that keeps a part of what was not synced, chosen by the seed: each write is lost, kept, cut or
     * replaced by zeros, whatever became of the others, and the last changes of names are lost. {@link FaultRule} reports
     * the seed and what became of each change when the test fails.
     * <p>
     * The seed repeats a crash only after the same writes in the same order, so not in a node, whose threads interleave.
     */
    public DiskImage tornCrash(Path directory, long seed) throws IOException
    {
        List<String> report = new ArrayList<>();
        DiskImage image = crashable.tornCrash(unwrap(directory), seed, report);
        FaultRule.tornCrash(seed, report);
        return image;
    }

    /** @return what a machine crash would lose now: the files with unsynced content and the unsynced changes of names */
    public List<String> unsynced(Path directory)
    {
        return crashable.unsynced(unwrap(directory));
    }
}
