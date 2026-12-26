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

package org.apache.cassandra.index.json.journal;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.FileSystem;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import javax.annotation.Nullable;

import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.fault.CrashKind;
import org.apache.cassandra.index.json.fault.DiskImage;
import org.apache.cassandra.index.json.fault.FaultyFileSystem;
import org.apache.cassandra.index.json.fault.FileFaults;
import org.apache.cassandra.io.filesystem.ListenableFileSystem.Unsubscribable;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileSystems;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.SyncUtil;

/**
 * Data directories in memory for the {@link Journal}, with their faults and crashes, a clock that the test moves, and
 * the {@link JournalDisk}s, whose batches the test runs itself unless it asks for their threads.
 */
final class JournalDirectories implements AutoCloseable
{
    static final long FILE_SIZE = 1 << 14;
    static final long TIMEOUT_NANOS = TimeUnit.SECONDS.toNanos(30);
    /** Names the root of each instance. */
    private static int count;

    /** The time stands still until the test moves it. */
    static final class TestClock implements Clock
    {
        private volatile long nanos = 1;
        private volatile long millis = JournalFiles.WALL_CLOCK;
        private volatile boolean isNextReadFailed;

        /** The next read of the time throws. */
        void failNextRead()
        {
            isNextReadFailed = true;
        }

        void advance(long duration, TimeUnit unit)
        {
            nanos += unit.toNanos(duration);
        }

        void setMillis(long millis)
        {
            this.millis = millis;
        }

        @Override
        public long nanoTime()
        {
            if (isNextReadFailed)
            {
                isNextReadFailed = false;
                throw new IllegalStateException("No time");
            }
            return nanos;
        }

        @Override
        public long currentTimeMillis()
        {
            return millis;
        }
    }

    /** The file system of a test class, installed as that of Cassandra. */
    static final class InMemory implements AutoCloseable
    {
        final FileFaults faults = new FileFaults();
        final FaultyFileSystem fileSystem;
        private final WithProperties properties;
        private final Unsubscribable installed;

        InMemory()
        {
            properties = FaultyFileSystem.properties();
            fileSystem = FaultyFileSystem.create(FileSystems.jimfs(), faults);
            installed = fileSystem.install();
        }

        @Override
        public void close()
        {
            installed.close();
            properties.close();
        }
    }

    /** Where the files of an image are written to be read by a startup. */
    private static final FileSystem STORED = FileSystems.jimfs();
    private static int storedCount;

    private static final Pattern FILE = Pattern.compile("(\\d+)((\\.[ab])?\\.log)");

    final InMemory memory;
    final Path root;
    final TestClock clock = new TestClock();
    final JournalDisks disks;
    @Nullable
    private final ScheduledExecutorService checks;
    final List<Journal.Location> locations = new ArrayList<>();

    /**
     * @param hasThreads whether the disks have their threads, the periodic checks and the time of the system
     */
    JournalDirectories(InMemory memory, int directories, boolean hasThreads)
    {
        this.memory = memory;
        this.root = memory.fileSystem.getPath("/journal-" + count++);
        this.checks = hasThreads ? Executors.newSingleThreadScheduledExecutor() : null;
        this.disks = hasThreads ? new JournalDisks(Clock.Global.clock(), checks) : new JournalDisks(clock, false);
        for (int i = 0; i < directories; i++)
        {
            Path data = root.resolve("d" + i);
            try
            {
                Files.createDirectories(data);
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
            locations.add(new Journal.Location(data, data.resolve("ks/table/json_index/journal")));
        }
    }

    Journal journal(JournalState state, long firstFileNumber, long fileSize)
    {
        return journal(state, firstFileNumber, fileSize, TIMEOUT_NANOS);
    }

    Journal journal(JournalState state, long firstFileNumber, long fileSize, long timeoutNanos)
    {
        Journal.Identity identity = new Journal.Identity(JournalSamples.TABLE, JournalSamples.NONCE,
                                                         JournalSamples.header(1, 0, 1).definitionHash(), 1);
        return new Journal(identity, state, firstFileNumber, locations, disks, fileSize, () -> timeoutNanos);
    }

    JournalDisk disk(int directory)
    {
        return disks.disk(locations.get(directory).dataDirectory);
    }

    /**
     * Runs the batches of the disks until they have no work.
     */
    void runDisks()
    {
        boolean isAny = true;
        while (isAny)
        {
            isAny = false;
            for (int i = 0; i < locations.size(); i++)
                isAny |= disk(i).runBatch();
        }
    }

    DiskImage crash(CrashKind kind) throws IOException
    {
        return memory.fileSystem.crash(kind, root);
    }

    /**
     * @return the journal files of an image, by copy and number
     */
    static Map<String, TreeMap<Long, JournalFiles.Read>> read(Map<Path, byte[]> files) throws IOException
    {
        Map<String, TreeMap<Long, JournalFiles.Read>> copies = new TreeMap<>();
        for (Map.Entry<Path, byte[]> file : files.entrySet())
        {
            Matcher matcher = FILE.matcher(file.getKey().getFileName().toString());
            if (matcher.matches())
                copies.computeIfAbsent(file.getKey().getParent() + "/*" + matcher.group(2), key -> new TreeMap<>())
                      .put(Long.parseLong(matcher.group(1)), JournalFiles.read(file.getValue()));
        }
        return copies;
    }

    static boolean isGood(JournalFiles.Read read)
    {
        return read.status() == JournalFileReader.Status.COMPLETE
               || read.status() == JournalFileReader.Status.TORN_TAIL;
    }

    /**
     * @return the file that a startup goes on from: the newest one of each copy, unless it is damaged, and among them
     * the one with the highest sequence
     */
    static JournalFiles.Read newest(Map<Path, byte[]> files) throws IOException
    {
        JournalFiles.Read newest = null;
        for (TreeMap<Long, JournalFiles.Read> copy : read(files).values())
        {
            JournalFiles.Read read = copy.lastEntry().getValue();
            if (isGood(read) && (newest == null || lastSequence(read) > lastSequence(newest)))
                newest = read;
        }
        if (newest == null)
            throw new AssertionError("No journal file can be read among " + files.keySet());
        return newest;
    }

    /**
     * @return what a startup reads from these files
     */
    static StoredJournal stored(Map<Path, byte[]> files) throws IOException
    {
        Path root = Files.createDirectory(STORED.getPath("/stored-" + storedCount++));
        try
        {
            TreeMap<Path, Path> directories = new TreeMap<>();
            for (Map.Entry<Path, byte[]> file : files.entrySet())
            {
                Path directory = file.getKey().getParent();
                Path copy = directories.get(directory);
                if (copy == null)
                {
                    copy = Files.createDirectory(root.resolve(Integer.toString(directories.size())));
                    directories.put(directory, copy);
                }
                Files.write(copy.resolve(file.getKey().getFileName().toString()), file.getValue());
            }
            return StoredJournal.read(JournalSamples.TABLE, JournalSamples.NONCE,
                                      JournalSamples.header(1, 0, 1).definitionHash(), directories.values(),
                                      JournalSamples.PARTITIONER);
        }
        finally
        {
            try (Stream<Path> written = Files.walk(root))
            {
                for (Path path : written.sorted(Comparator.reverseOrder()).toArray(Path[]::new))
                    Files.delete(path);
            }
        }
    }

    static long lastSequence(JournalFiles.Read read)
    {
        List<JournalEntry> records = read.records();
        return records.isEmpty() ? read.result.header().checkpointSequence()
                                 : records.get(records.size() - 1).sequence();
    }

    /**
     * @return the state that a file gives, before its open transactions are resolved
     */
    static JournalState replay(JournalFiles.Read read)
    {
        JournalState state = new JournalState(read.checkpoint(), read.result.header().checkpointSequence());
        for (JournalEntry entry : read.records())
            state.apply(entry);
        state.durable(state.lastSequence());
        return state;
    }

    /**
     * Gives back the memory of the files.
     */
    void delete()
    {
        new File(root).deleteRecursive();
        // else the file system keeps every deletion, which a crash could undo
        SyncUtil.trySyncDir(new File(root.getParent()));
    }

    @Override
    public void close() throws InterruptedException
    {
        boolean isEnded = disks.shutdown(TimeUnit.MINUTES.toNanos(1));
        if (checks != null)
            checks.shutdownNow();
        delete();
        if (!isEnded)
            throw new AssertionError("A journal thread has not ended");
    }
}
