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
package org.apache.cassandra.index.json.vector;

import java.io.Closeable;
import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.github.jbellis.jvector.graph.ImmutableGraphIndex;
import io.github.jbellis.jvector.quantization.ProductQuantization;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;

import org.apache.cassandra.index.json.vector.VectorFileHeader.Kind;

/**
 * The files of one vector store: its segments, logs and codebooks, and the manifest, which says which of them there are.
 * They are in {@code <directory of the stores>/<creation nonce of the index>/<incarnation>}.
 * <p>
 * A new file is written and synced before a {@link Change} adds it. The change writes a new manifest, and only when that
 * is durable are the files deleted that it does not list, once nobody uses them. So a crash finds the old or the new
 * set, each complete. {@link #open} deletes what neither has.
 * <p>
 * The newest manifest and the one before it are kept. The older one only serves when the newest is damaged: the files
 * that it alone lists are deleted, and are then reported as lost.
 */
public final class VectorStoreFiles implements Closeable
{
    private static final Logger logger = LoggerFactory.getLogger(VectorStoreFiles.class);

    private final StoreDirectory directory;
    private final long bootCounter;

    // guarded by this
    private Manifest manifest;
    private long nextVersion;
    private long nextFile;
    /** Why no manifest is written any more: which of the last two a restart finds is not known. */
    @Nullable
    private IOException failure;
    private boolean isClosed;

    // by number, replaced under this
    private volatile Map<Long, VectorSegment> segments = Map.of();
    private volatile Map<Long, VectorLog> logs = Map.of();
    private volatile Map<Long, Codebook> codebooks = Map.of();
    private final Map<Long, IOException> damagedFiles = new TreeMap<>();

    private VectorStoreFiles(StoreDirectory directory, long bootCounter, Manifest manifest, long nextVersion, long nextFile)
    {
        this.directory = directory;
        this.bootCounter = bootCounter;
        this.manifest = manifest;
        this.nextVersion = nextVersion;
        this.nextFile = nextFile;
    }

    /** What the vectors of a store have in common, from the definition of its index. */
    public static final class Options
    {
        final String nonce;
        final int dimension;
        final VectorSimilarityFunction similarity;
        final MemoryLocker locker;

        public Options(String nonce, int dimension, VectorSimilarityFunction similarity, MemoryLocker locker)
        {
            if (dimension <= 0)
                throw new IllegalArgumentException("A vector cannot have the dimension " + dimension);
            this.nonce = nonce;
            this.dimension = dimension;
            this.similarity = similarity;
            this.locker = locker;
        }
    }

    private static StoreDirectory directory(Path stores, Options options, long incarnation)
    {
        return new StoreDirectory(stores.toAbsolutePath().resolve(options.nonce).resolve(Long.toString(incarnation)),
                                  new StoreId(options.nonce, incarnation), options.dimension, options.similarity,
                                  options.locker);
    }

    /**
     * Creates an empty store, of the incarnation after the highest one in the directory. The others stay as they are,
     * until {@link #deleteOtherIncarnations}.
     *
     * @param stores the directory of the stores of every index
     * @param bootCounter that of this process
     */
    public static VectorStoreFiles create(Path stores, Options options, long bootCounter) throws IOException
    {
        List<Long> incarnations = incarnations(stores.resolve(options.nonce));
        StoreDirectory directory = directory(stores, options, incarnations.isEmpty() ? 1 : incarnations.get(0) + 1);
        VectorFiles.createDirectories(directory.path);
        Manifest empty = new Manifest(1, bootCounter, options.dimension, 1, List.of(), List.of(), List.of());
        VectorStoreFiles store = new VectorStoreFiles(directory, bootCounter, empty, 1, 1);
        store.writeManifest(List.of(), List.of(), List.of());
        return store;
    }

    /**
     * Opens the highest incarnation that has a valid manifest, and deletes the files that the manifest does not list and
     * the other incarnations. Nothing is deleted when it throws.
     * <p>
     * A segment, a log or a codebook that is damaged does not prevent it: see {@link VectorSegment#state} and
     * {@link #damagedFiles}. They stay in the manifest until a {@link Change} removes them. Each log has to be replayed.
     *
     * @return {@code null} when the index has no store in the directory
     * @throws CorruptVectorFileException when there is one, and no manifest is valid
     * @throws UnsupportedVectorStoreException when this release does not know its format or a codebook
     */
    @Nullable
    public static VectorStoreFiles open(Path stores, Options options, long bootCounter) throws IOException
    {
        CorruptVectorFileException damage = null;
        for (long incarnation : incarnations(stores.resolve(options.nonce)))
        {
            StoreDirectory directory = directory(stores, options, incarnation);
            List<StoreDirectory.Listed> files = directory.list();
            Manifest manifest = null;
            try
            {
                manifest = newestManifest(directory, files);
            }
            catch (CorruptVectorFileException e)
            {
                logger.error("No manifest in {} can be read", directory.path, e);
                damage = e;
            }
            if (manifest == null)
                continue;
            if (manifest.dimension != options.dimension)
                throw new CorruptVectorFileException("The vectors of " + directory.path + " have the dimension "
                                                     + manifest.dimension + ", and the index " + options.dimension);
            long highestVersion = 0;
            long highestFile = manifest.nextFile - 1;
            for (StoreDirectory.Listed file : files)
            {
                if (file.kind == Kind.MANIFEST)
                    highestVersion = Math.max(highestVersion, file.number);
                else
                    highestFile = Math.max(highestFile, file.number);
            }
            VectorStoreFiles store = new VectorStoreFiles(directory, bootCounter, manifest, highestVersion + 1,
                                                          highestFile + 1);
            try
            {
                store.openFiles();
            }
            catch (IOException | RuntimeException | Error e)
            {
                store.close();
                throw e;
            }
            try
            {
                store.deleteUnlisted(files);
                store.deleteOtherIncarnations();
            }
            catch (IOException e)
            {
                logger.warn("Cannot delete what is left over near {}; the next start of the store will", directory.path, e);
            }
            return store;
        }
        if (damage != null)
            throw damage;
        return null;
    }

    /** @return the incarnations that have a directory, the highest first */
    private static List<Long> incarnations(Path index) throws IOException
    {
        List<Long> incarnations = new ArrayList<>();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(index))
        {
            for (Path path : stream)
            {
                if (path.getFileName().toString().matches("[1-9]\\d{0,17}"))
                    incarnations.add(Long.parseLong(path.getFileName().toString()));
            }
        }
        catch (NoSuchFileException e)
        {
            return incarnations;
        }
        incarnations.sort(Comparator.reverseOrder());
        return incarnations;
    }

    /**
     * @return {@code null} when there is no manifest: the creation of the store was interrupted
     * @throws CorruptVectorFileException when every one is damaged
     */
    @Nullable
    private static Manifest newestManifest(StoreDirectory directory, List<StoreDirectory.Listed> files) throws IOException
    {
        List<Long> versions = new ArrayList<>();
        for (StoreDirectory.Listed file : files)
        {
            if (file.kind == Kind.MANIFEST && !file.isTemporary)
                versions.add(file.number);
        }
        versions.sort(Comparator.reverseOrder());
        CorruptVectorFileException damage = null;
        for (long version : versions)
        {
            try
            {
                Manifest manifest = Manifest.read(directory.file(Kind.MANIFEST, version), directory.id, version);
                if (damage != null)
                    logger.error("The newest manifest in {} cannot be read, and version {} takes its place",
                                 directory.path, version, damage);
                return manifest;
            }
            catch (CorruptVectorFileException e)
            {
                if (damage == null)
                    damage = e;
                else
                    damage.addSuppressed(e);
            }
        }
        if (damage != null)
            throw damage;
        return null;
    }

    private void openFiles() throws IOException
    {
        Map<Long, Codebook> openCodebooks = new TreeMap<>();
        for (Codebook.Entry entry : manifest.codebooks)
        {
            try
            {
                openCodebooks.put(entry.number, Codebook.open(directory.file(Kind.CODEBOOK, entry.number), directory.id,
                                                              entry, directory.dimension));
            }
            catch (CorruptVectorFileException | NoSuchFileException e)
            {
                damaged(entry.number, e);
            }
        }
        codebooks = openCodebooks;
        // assigned as they are opened, for close() after a failure
        Map<Long, VectorSegment> openSegments = new TreeMap<>();
        segments = openSegments;
        for (SegmentEntry entry : manifest.segments)
        {
            VectorSegment segment = VectorSegment.open(directory, entry, openCodebooks.get(entry.codebook));
            segment.listed();
            openSegments.put(entry.number, segment);
            if (segment.state() != VectorSegment.State.READY)
                damaged(entry.number, segment.failure());
        }
        Map<Long, VectorLog> openLogs = new TreeMap<>();
        logs = openLogs;
        for (VectorLog.Entry entry : manifest.logs)
        {
            try
            {
                VectorLog log = VectorLog.open(directory.file(Kind.LOG, entry.number), directory.id, entry,
                                               directory.dimension);
                log.listed();
                openLogs.put(entry.number, log);
            }
            catch (CorruptVectorFileException | NoSuchFileException e)
            {
                damaged(entry.number, e);
            }
        }
    }

    private void damaged(long number, IOException e)
    {
        logger.error("File {} of the vector store {} cannot be used", number, directory.path, e);
        damagedFiles.put(number, e);
    }

    private void deleteUnlisted(List<StoreDirectory.Listed> files) throws IOException
    {
        Set<Path> listed = new HashSet<>();
        for (Codebook.Entry codebook : manifest.codebooks)
            listed.add(directory.file(Kind.CODEBOOK, codebook.number));
        for (VectorSegment segment : segments.values())
            listed.addAll(segment.paths());
        for (VectorLog.Entry log : manifest.logs)
            listed.add(directory.file(Kind.LOG, log.number));
        for (StoreDirectory.Listed file : files)
        {
            if (file.isTemporary || file.kind != Kind.MANIFEST && !listed.contains(file.path))
                Files.delete(file.path);
        }
        deleteOldManifests(files);
        VectorFiles.syncDirectory(directory.path);
    }

    /** Leaves the current manifest and the one before it. */
    private void deleteOldManifests(List<StoreDirectory.Listed> files) throws IOException
    {
        long previous = 0;
        for (StoreDirectory.Listed file : files)
        {
            if (isManifest(file) && file.number < manifest.version)
                previous = Math.max(previous, file.number);
        }
        for (StoreDirectory.Listed file : files)
        {
            if (isManifest(file) && file.number != previous && file.number != manifest.version)
                Files.delete(file.path);
        }
    }

    private static boolean isManifest(StoreDirectory.Listed file)
    {
        return file.kind == Kind.MANIFEST && !file.isTemporary;
    }

    /** Deletes the directories of every other incarnation, which this one replaces. */
    public void deleteOtherIncarnations() throws IOException
    {
        Path index = directory.path.getParent();
        for (long incarnation : incarnations(index))
        {
            if (incarnation == directory.id.incarnation)
                continue;
            Path other = index.resolve(Long.toString(incarnation));
            try (DirectoryStream<Path> files = Files.newDirectoryStream(other))
            {
                for (Path file : files)
                    Files.delete(file);
            }
            Files.delete(other);
        }
        VectorFiles.syncDirectory(index);
    }

    public Path directory()
    {
        return directory.path;
    }

    public long incarnation()
    {
        return directory.id.incarnation;
    }

    /** @return the version of the manifest */
    public synchronized long version()
    {
        return manifest.version;
    }

    /** @return the boot counter of the process that wrote the manifest */
    public synchronized long bootCounter()
    {
        return manifest.bootCounter;
    }

    /** @return the segments of the manifest, in the order of their numbers, also those that are not ready */
    public Collection<VectorSegment> segments()
    {
        return segments.values();
    }

    /** @return the logs of the manifest that can be read, in the order of their numbers */
    public Collection<VectorLog> logs()
    {
        return logs.values();
    }

    /** @return the codebooks of the manifest that can be read, the newest last */
    public Collection<Codebook> codebooks()
    {
        return codebooks.values();
    }

    /** @return the files that were damaged when the store was opened and that the manifest still has, by number */
    public synchronized Map<Long, IOException> damagedFiles()
    {
        return Map.copyOf(damagedFiles);
    }

    private synchronized long allocateFile()
    {
        checkUsable();
        return nextFile++;
    }

    private void checkUsable()
    {
        if (isClosed)
            throw new IllegalStateException("The vector store " + directory.path + " is closed");
    }

    /**
     * @param vectors with at least one vector, by ordinal
     * @param graph its nodes are ordinals, unless {@link SegmentWriter#nodes} says otherwise
     */
    public SegmentWriter newSegment(VectorSource vectors, ImmutableGraphIndex graph)
    {
        return new SegmentWriter(directory, allocateFile(), vectors, graph);
    }

    /** @return a new log, which takes vectors once a {@link Change} has added it */
    public VectorLog newLog(VectorLog.Kind kind) throws IOException
    {
        long number = allocateFile();
        return VectorLog.create(directory.file(Kind.LOG, number), directory.id, new VectorLog.Entry(number, kind),
                                directory.dimension);
    }

    /** @return a new codebook, which a {@link Change} adds, before the first segment that uses it or with it */
    public Codebook newCodebook(ProductQuantization quantization) throws IOException
    {
        if (quantization.getOriginalDimension() != directory.dimension)
            throw new IllegalArgumentException("The codebook is for the dimension " + quantization.getOriginalDimension());
        long number = allocateFile();
        Codebook codebook = Codebook.write(directory.file(Kind.CODEBOOK, number), directory.id, number, quantization);
        VectorFiles.syncDirectory(directory.path);
        return codebook;
    }

    public Change change()
    {
        return new Change();
    }

    /**
     * One change of the set of files: all of it is durable after {@link #commit}, or nothing.
     */
    public final class Change
    {
        private final List<VectorSegment> addedSegments = new ArrayList<>();
        private final List<VectorLog> addedLogs = new ArrayList<>();
        private final List<Codebook> addedCodebooks = new ArrayList<>();
        private final Set<Long> removed = new HashSet<>();

        private Change()
        {
        }

        public Change add(VectorSegment segment)
        {
            addedSegments.add(segment);
            return this;
        }

        public Change add(VectorLog log)
        {
            addedLogs.add(log);
            return this;
        }

        public Change add(Codebook codebook)
        {
            addedCodebooks.add(codebook);
            return this;
        }

        /** @param number that of a segment, a log or a codebook */
        public Change remove(long number)
        {
            removed.add(number);
            return this;
        }

        /** Removes everything that the manifest has when the change is committed. */
        public Change removeAll()
        {
            synchronized (VectorStoreFiles.this)
            {
                for (SegmentEntry segment : manifest.segments)
                    removed.add(segment.number);
                for (VectorLog.Entry log : manifest.logs)
                    removed.add(log.number);
                for (Codebook.Entry codebook : manifest.codebooks)
                    removed.add(codebook.number);
            }
            return this;
        }

        private void markListed()
        {
            for (VectorSegment segment : addedSegments)
                segment.listed();
            for (VectorLog log : addedLogs)
                log.listed();
        }

        /**
         * Writes the manifest. Then the store takes over the caller's reference to each added segment and log, and
         * releases its own to those removed.
         *
         * @throws IOException when the change is not made, and can be tried again; or, when it is not known whether a
         * restart will find it, and no change can be made any more: see {@link VectorStoreFiles#failure}. The caller
         * then releases what the change adds, and the next start keeps or deletes its files
         */
        public void commit() throws IOException
        {
            VectorStoreFiles.this.commit(this);
        }
    }

    /** @return why the store takes no change any more, {@code null} when it does */
    @Nullable
    public synchronized IOException failure()
    {
        return failure;
    }

    private void commit(Change change) throws IOException
    {
        List<SharedFiles> retired = new ArrayList<>();
        List<Long> retiredCodebooks = new ArrayList<>();
        synchronized (this)
        {
            checkUsable();
            if (failure != null)
                throw new IOException("The vector store " + directory.path + " takes no change after a failure", failure);

            Set<Long> missing = new HashSet<>(change.removed);
            List<SegmentEntry> segmentEntries = new ArrayList<>();
            for (SegmentEntry segment : manifest.segments)
            {
                if (!missing.remove(segment.number))
                    segmentEntries.add(segment);
            }
            for (VectorSegment segment : change.addedSegments)
                segmentEntries.add(segment.entry);
            List<VectorLog.Entry> logEntries = new ArrayList<>();
            for (VectorLog.Entry log : manifest.logs)
            {
                if (!missing.remove(log.number))
                    logEntries.add(log);
            }
            for (VectorLog log : change.addedLogs)
                logEntries.add(log.entry);
            List<Codebook.Entry> codebookEntries = new ArrayList<>();
            for (Codebook.Entry codebook : manifest.codebooks)
            {
                if (!missing.remove(codebook.number))
                    codebookEntries.add(codebook);
                else
                    retiredCodebooks.add(codebook.number);
            }
            for (Codebook codebook : change.addedCodebooks)
                codebookEntries.add(codebook.entry);
            if (!missing.isEmpty())
                throw new IllegalArgumentException("The vector store " + directory.path + " has no files " + missing);

            try
            {
                writeManifest(codebookEntries, segmentEntries, logEntries);
            }
            catch (IOException e)
            {
                if (failure != null)
                    change.markListed();
                throw e;
            }
            change.markListed();

            Map<Long, VectorSegment> newSegments = new TreeMap<>(segments);
            Map<Long, VectorLog> newLogs = new TreeMap<>(logs);
            Map<Long, Codebook> newCodebooks = new TreeMap<>(codebooks);
            for (long number : change.removed)
            {
                VectorSegment segment = newSegments.remove(number);
                if (segment != null)
                    retired.add(segment);
                VectorLog log = newLogs.remove(number);
                if (log != null)
                    retired.add(log);
                newCodebooks.remove(number);
                damagedFiles.remove(number);
            }
            for (VectorSegment segment : change.addedSegments)
                newSegments.put(segment.number(), segment);
            for (VectorLog log : change.addedLogs)
                newLogs.put(log.number(), log);
            for (Codebook codebook : change.addedCodebooks)
                newCodebooks.put(codebook.number(), codebook);
            segments = newSegments;
            logs = newLogs;
            codebooks = newCodebooks;
        }
        // the manifest is durable: what remains is only a matter of space, which the next start would give back too
        for (SharedFiles files : retired)
            files.retire();
        try
        {
            for (long codebook : retiredCodebooks)
                Files.deleteIfExists(directory.file(Kind.CODEBOOK, codebook));
            synchronized (this)
            {
                deleteOldManifests(directory.list());
            }
        }
        catch (IOException e)
        {
            logger.warn("Cannot delete files of {} that are not used any more", directory.path, e);
        }
    }

    /**
     * Writes a new version, which becomes the current one. A version number is never used twice: a file that could not
     * be synced is not written again.
     */
    private synchronized void writeManifest(List<Codebook.Entry> codebookEntries, List<SegmentEntry> segmentEntries,
                                            List<VectorLog.Entry> logEntries) throws IOException
    {
        long version = nextVersion++;
        Manifest next = new Manifest(version, bootCounter, directory.dimension, nextFile, codebookEntries, segmentEntries,
                                     logEntries);
        String contradiction = next.contradiction();
        if (contradiction != null)
            throw new IllegalArgumentException("The vector store " + directory.path + ": " + contradiction);

        Path temporary = directory.temporaryManifest(version);
        try
        {
            next.write(temporary, directory.id);
        }
        catch (IOException e)
        {
            try
            {
                Files.deleteIfExists(temporary);
            }
            catch (IOException suppressed)
            {
                e.addSuppressed(suppressed);
            }
            throw e;
        }
        try
        {
            Files.move(temporary, directory.file(Kind.MANIFEST, version), StandardCopyOption.ATOMIC_MOVE);
            VectorFiles.syncDirectory(directory.path);
        }
        catch (IOException e)
        {
            // a restart finds the old or the new manifest: the files of both have to stay
            failure = e;
            throw e;
        }
        manifest = next;
    }

    /**
     * Releases the files. They are closed once nobody uses them, and not deleted. Unsynced records of a log are only
     * as durable as the operating system makes them.
     */
    @Override
    public void close()
    {
        synchronized (this)
        {
            if (isClosed)
                return;
            isClosed = true;
        }
        for (VectorSegment segment : segments.values())
            segment.release();
        for (VectorLog log : logs.values())
            log.release();
    }
}
