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
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.github.jbellis.jvector.graph.ImmutableGraphIndex;
import io.github.jbellis.jvector.quantization.ProductQuantization;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;

import org.apache.cassandra.index.json.vector.SharedFiles.Listing;
import org.apache.cassandra.index.json.vector.VectorFileHeader.Kind;

/**
 * The files of one vector store: its segments, logs and codebooks, and the manifest, which says which of them there are.
 * They are in {@code <directory of the stores>/<creation nonce of the index>/<incarnation>}.
 * <p>
 * A new file is written and synced before a {@link Change} adds it. The change writes the next version of the manifest,
 * in two copies, and only when both are durable are the files deleted that it does not list, once nobody uses them. So a
 * crash finds the old or the new set, each complete. {@link #open} deletes what neither has. One copy of a version is
 * enough, and no older version ever takes the place of a newer one, whose files would be deleted.
 * <p>
 * <b>Threads.</b> Every method can be called by any thread. Changes wait for each other, and for the disk; {@link
 * #acquire} waits for nothing. A thread that writes, or opens the store, must not be interrupted: the interrupt closes
 * the file that it uses. One that is interrupted already at the call gets an {@link
 * org.apache.cassandra.index.json.engine.OperationStoppedException} and has changed nothing. So does one that is
 * interrupted while it reads, and the other readers of the file are not affected.
 */
public final class VectorStoreFiles implements Closeable
{
    private static final Logger logger = LoggerFactory.getLogger(VectorStoreFiles.class);

    private final StoreDirectory directory;
    private final long bootCounter;
    /** Replaced under this. */
    private volatile FileSet current;

    // guarded by this
    /** The thread in {@link #whileUnchanged}. */
    @Nullable
    private Thread unchangedFor;
    private long nextVersion;
    private long nextFile;
    /** Why it is not known which version a restart finds: the one of {@link #current}, or one that failed half-way. */
    @Nullable
    private Throwable failure;
    /** What the versions that failed half-way would have added. */
    private final Set<SharedFiles> inDoubt = Collections.newSetFromMap(new IdentityHashMap<>());
    private final List<Long> versionsInDoubt = new ArrayList<>();

    private VectorStoreFiles(StoreDirectory directory, long bootCounter, FileSet files, long nextVersion, long nextFile)
    {
        this.directory = directory;
        this.bootCounter = bootCounter;
        this.current = files;
        this.nextVersion = nextVersion;
        this.nextFile = nextFile;
    }

    /** What the vectors of a store have in common, from the definition of its index, and what the node gives it. */
    public static final class Options
    {
        final String nonce;
        final int dimension;
        final VectorSimilarityFunction similarity;
        final MemoryLocker locker;
        final Executor cleaner;
        final Executor loader;

        /**
         * @param cleaner runs what would keep a search waiting: it closes, unlocks and deletes files that are not used any
         * more
         * @param loader reads the files of an opened store into memory, which can take minutes. What the cleaner does frees
         * memory and disk and is not to wait for it: they share no thread. No thread of the two is interrupted
         */
        public Options(String nonce, int dimension, VectorSimilarityFunction similarity, MemoryLocker locker,
                       Executor cleaner, Executor loader)
        {
            if (dimension <= 0)
                throw new IllegalArgumentException("A vector cannot have the dimension " + dimension);
            this.nonce = nonce;
            this.dimension = dimension;
            this.similarity = similarity;
            this.locker = locker;
            this.cleaner = cleaner;
            this.loader = loader;
        }
    }

    private static StoreDirectory directory(Path stores, Options options, long incarnation)
    {
        return new StoreDirectory(stores.toAbsolutePath().resolve(options.nonce).resolve(Long.toString(incarnation)),
                                  new StoreId(options.nonce, incarnation), options.dimension, options.similarity,
                                  options.locker, options.cleaner, options.loader);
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
        ReadFile.checkNotInterrupted();
        List<Long> incarnations = incarnations(stores.resolve(options.nonce));
        StoreDirectory directory = directory(stores, options, incarnations.isEmpty() ? 1 : incarnations.get(0) + 1);
        VectorFiles.createDirectories(directory.path);
        Manifest empty = new Manifest(1, bootCounter, options.dimension, 1, List.of(), List.of(), List.of());
        writeCopies(directory, empty);
        publishCopies(directory, empty.version);
        return new VectorStoreFiles(directory, bootCounter,
                                    new FileSet(directory, empty, List.of(), List.of(), List.of()), 2, 1);
    }

    /**
     * Opens the highest incarnation that has a manifest, and deletes the files that the manifest does not list and the
     * other incarnations. Nothing is deleted when it throws.
     * <p>
     * A segment, a log or a codebook that is damaged or cannot be read does not prevent it: see its state. It stays in the
     * manifest until a {@link Change} removes it. Each log that is ready has to be replayed. The files that searches read
     * at every step are read into memory meanwhile.
     *
     * @return {@code null} when the index has no store in the directory
     * @throws CorruptVectorFileException when there is one, and its manifest is damaged
     * @throws UnsupportedVectorStoreException when this release does not know its format or a codebook
     * @throws IOException when the directory or the manifest cannot be read, which says nothing of their content, or the
     * directory cannot be synced
     */
    @Nullable
    public static VectorStoreFiles open(Path stores, Options options, long bootCounter) throws IOException
    {
        ReadFile.checkNotInterrupted();
        for (long incarnation : incarnations(stores.resolve(options.nonce)))
        {
            StoreDirectory directory = directory(stores, options, incarnation);
            List<StoreDirectory.Listed> files = directory.list();
            long version = 0;
            long highestVersion = 0;
            long highestFile = 0;
            for (StoreDirectory.Listed file : files)
            {
                if (file.kind != Kind.MANIFEST)
                {
                    highestFile = Math.max(highestFile, file.number);
                    continue;
                }
                highestVersion = Math.max(highestVersion, file.number);
                if (!file.isTemporary)
                    version = Math.max(version, file.number);
            }
            // without a manifest the creation of the incarnation was interrupted
            if (version > 0)
                return open(directory, files, version, highestVersion + 1, highestFile + 1, bootCounter);
        }
        return null;
    }

    private static VectorStoreFiles open(StoreDirectory directory, List<StoreDirectory.Listed> files, long version,
                                         long nextVersion, long nextFile, long bootCounter) throws IOException
    {
        TwoCopies<Manifest> copies = Manifest.read(directory, version);
        Manifest manifest = copies.value;
        if (manifest.dimension != directory.dimension)
            throw new CorruptVectorFileException("The vectors of " + directory.path + " have the dimension "
                                                 + manifest.dimension + ", and the index " + directory.dimension);
        boolean isTwice = copies.repair(directory);
        // the process that wrote the version may have ended before this, and what it does not list goes now
        VectorFiles.syncDirectory(directory.path);
        VectorStoreFiles store = new VectorStoreFiles(directory, bootCounter, openFiles(directory, manifest), nextVersion,
                                                      Math.max(nextFile, manifest.nextFile));
        if (isTwice)
        {
            store.deleteUnlisted(files);
            try
            {
                store.deleteOtherIncarnations();
            }
            catch (IOException e)
            {
                logger.warn("Cannot delete what is left over near {}; the next start of the store will", directory.path, e);
            }
        }
        store.loadInMemory(store.current.segments());
        return store;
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

    private static FileSet openFiles(StoreDirectory directory, Manifest manifest) throws IOException
    {
        Map<Long, Codebook> codebooks = new TreeMap<>();
        Map<Long, VectorSegment> segments = new TreeMap<>();
        Map<Long, VectorLog> logs = new TreeMap<>();
        List<SharedFiles> opened = new ArrayList<>();
        try
        {
            for (Codebook.Entry entry : manifest.codebooks)
                codebooks.put(entry.number, opened(Codebook.open(directory, entry, Listing.LISTED), opened));
            for (SegmentEntry entry : manifest.segments)
                segments.put(entry.number, opened(VectorSegment.open(directory, entry, codebooks.get(entry.codebook),
                                                                     Listing.LISTED, null), opened));
            for (VectorLog.Entry entry : manifest.logs)
                logs.put(entry.number, opened(VectorLog.open(directory, entry, Listing.LISTED), opened));
            return new FileSet(directory, manifest, segments.values(), logs.values(), codebooks.values());
        }
        finally
        {
            // the set has its own references
            for (SharedFiles files : opened)
                files.release();
        }
    }

    private static <T extends SharedFiles> T opened(T files, List<SharedFiles> opened)
    {
        opened.add(files);
        if (files.state() != FileState.READY)
            logger.error("The files {} of a vector store are {}", files.paths(), files.state(), files.failure());
        return files;
    }

    private void loadInMemory(Collection<VectorSegment> segments)
    {
        for (VectorSegment segment : segments)
        {
            try
            {
                directory.loader.execute(() -> {
                    // a segment that is replaced meanwhile does not wait for its turn to be deleted
                    if (!segment.tryAcquire())
                        return;
                    try
                    {
                        segment.loadInMemory();
                    }
                    catch (RuntimeException e)
                    {
                        logger.warn("Cannot read segment {} of {} into memory", segment.number(), directory.path, e);
                    }
                    finally
                    {
                        segment.release();
                    }
                });
            }
            catch (RejectedExecutionException e)
            {
                // the process ends
                return;
            }
        }
    }

    private void deleteUnlisted(List<StoreDirectory.Listed> files)
    {
        Set<Path> listed = new HashSet<>(directory.copies(Kind.MANIFEST, current.version()));
        for (SharedFiles used : current.all())
            listed.addAll(used.paths());
        for (StoreDirectory.Listed file : files)
        {
            if (!listed.contains(file.path))
                SharedFiles.delete(file.path);
        }
    }

    /** Deletes the directories of every other incarnation, which this one replaces. */
    public void deleteOtherIncarnations() throws IOException
    {
        Path index = directory.path.getParent();
        IOException failure = null;
        for (long incarnation : incarnations(index))
        {
            if (incarnation == directory.id.incarnation)
                continue;
            Path other = index.resolve(Long.toString(incarnation));
            try (DirectoryStream<Path> files = Files.newDirectoryStream(other))
            {
                for (Path file : files)
                    SharedFiles.delete(file);
                Files.delete(other);
            }
            catch (IOException e)
            {
                if (failure == null)
                    failure = e;
                else
                    failure.addSuppressed(e);
            }
        }
        VectorFiles.syncDirectory(index);
        if (failure != null)
            throw failure;
    }

    /** @return what the recent graphs and the searches of the store have allocated outside the heap */
    public long nativeBytes()
    {
        return directory.nativeBytes.get();
    }

    public Path directory()
    {
        return directory.path;
    }

    public long incarnation()
    {
        return directory.id.incarnation;
    }

    /**
     * @return the files of the store, in the state of one moment. The caller releases them
     */
    public FileSet acquire()
    {
        while (true)
        {
            checkUsable();
            FileSet files = current;
            if (files.tryAcquire())
                return files;
        }
    }

    /**
     * @return for how long the oldest {@link FileSet} that somebody still holds has been replaced, 0 when there is none. One
     * that is never released keeps its files on the disk, and in memory
     */
    public long oldestReplacedNanos()
    {
        long oldest = 0;
        for (FileSet files : directory.replacedSets)
            oldest = Math.max(oldest, files.replacedNanos());
        return oldest;
    }

    /** @return the bytes of the files that were replaced and are not deleted yet, since somebody holds them */
    public long bytesToDelete() throws IOException
    {
        return directory.unwantedBytes();
    }

    public interface FileSetAction
    {
        void run(FileSet files) throws IOException;
    }

    /**
     * Runs the action while every change waits, and {@link #close}, so that the manifest on the disk is that of the
     * files: to copy or link the store. Meanwhile logs are written, and new files. The action can make no change, nor wait
     * for one.
     *
     * @throws IOException also when it is not known which manifest a restart would find
     */
    public void whileUnchanged(FileSetAction action) throws IOException
    {
        FileSet files;
        synchronized (this)
        {
            awaitAction();
            files = acquire();
            if (failure != null)
            {
                files.release();
                throw new IOException("The last change of " + directory.path + " failed half-way", failure);
            }
            unchangedFor = Thread.currentThread();
        }
        try
        {
            action.run(files);
        }
        finally
        {
            files.release();
            synchronized (this)
            {
                unchangedFor = null;
                notifyAll();
            }
        }
    }

    /** Waits for the end of {@link #whileUnchanged}. Called under this, which it leaves meanwhile. */
    private void awaitAction()
    {
        if (unchangedFor == Thread.currentThread())
            throw new IllegalStateException(directory.path + " is not to be changed by who needs it unchanged");
        boolean isInterrupted = false;
        while (unchangedFor != null)
        {
            try
            {
                wait();
            }
            catch (InterruptedException e)
            {
                isInterrupted = true;
            }
        }
        if (isInterrupted)
            Thread.currentThread().interrupt();
    }

    private synchronized long allocateFile()
    {
        checkUsable();
        return nextFile++;
    }

    private void checkUsable()
    {
        directory.checkUsable();
    }

    /**
     * @param vectors with at least one vector, by ordinal
     * @param graph its nodes are ordinals, unless {@link SegmentWriter#nodes} says otherwise
     */
    public SegmentWriter newSegment(VectorSource vectors, ImmutableGraphIndex graph)
    {
        return new SegmentWriter(directory, allocateFile(), vectors, graph);
    }

    /**
     * Makes the codes of a segment again from its stored vectors, when the codes or their codebook are lost or a newer
     * codebook is there. The graph stays. What is found damaged meanwhile is listed, as by {@link #withoutDamaged}.
     *
     * @return the segment with the new codes: a {@link Change} removes the number of the segment and adds this one, which
     * has the same number. Or it is released
     * @throws CorruptVectorFileException when something else of the segment is damaged, or too many of its vectors: see its
     * state
     * @throws IllegalStateException when the store is closed, also if that happens meanwhile
     */
    public VectorSegment newCodes(VectorSegment segment, Codebook codebook) throws IOException
    {
        ReadFile.checkNotInterrupted();
        return SegmentWriter.withCodes(directory, segment, codebook, allocateFile());
    }

    /**
     * Writes the tokens and the keys of a segment again, when one of the files is damaged. Nothing else changes, but that
     * the vectors without a name are absent from then on, whatever the names of a later call are.
     *
     * @return the segment with the new files, as that of {@link #newCodes}
     * @throws TooManyUnnamedVectorsException when the segment has to be built again instead
     */
    public VectorSegment newNames(VectorSegment segment, VectorNames names) throws IOException
    {
        ReadFile.checkNotInterrupted();
        return SegmentWriter.withNames(directory, segment, names, allocateFile(), VectorSegment.MAX_UNNAMED_VECTORS);
    }

    /**
     * Lists the stored vectors that were found damaged, so that nothing uses them any more, and with them those that shared
     * such a node and that no walk would find. No file is written but the manifest.
     *
     * @return the segment without these vectors, as that of {@link #newCodes}
     */
    public VectorSegment withoutDamaged(VectorSegment segment) throws IOException
    {
        ReadFile.checkNotInterrupted();
        checkUsable();
        return SegmentWriter.withoutDamaged(directory, segment);
    }

    /** @return a new log, which takes vectors once a {@link Change} has added it */
    public VectorLog newLog(VectorLog.Kind kind) throws IOException
    {
        ReadFile.checkNotInterrupted();
        return VectorLog.create(directory, new VectorLog.Entry(allocateFile(), kind));
    }

    /**
     * @param training the number of the training, higher than those of the earlier ones, and the same in every store that
     * gets the codebook
     * @param trainedVectors how many vectors the index had then
     * @return a new codebook, which a {@link Change} adds, before the first segment that uses it or with it
     */
    public Codebook newCodebook(ProductQuantization quantization, long training, long trainedVectors) throws IOException
    {
        if (quantization.getOriginalDimension() != directory.dimension)
            throw new IllegalArgumentException("The codebook is for the dimension " + quantization.getOriginalDimension());
        ReadFile.checkNotInterrupted();
        return Codebook.write(directory, allocateFile(), quantization, training, trainedVectors);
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
        /** By log that is removed, the length up to which its records were taken. */
        private final Map<VectorLog, Long> takenLogs = new IdentityHashMap<>();
        private final List<VectorLog> lostLogs = new ArrayList<>();
        private boolean isEverythingRemoved;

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

        /** @param number that of a segment or a codebook */
        public Change remove(long number)
        {
            removed.add(number);
            return this;
        }

        /**
         * Removes a log whose records are in what the change adds, or are not wanted. When it has others, which were
         * appended since, {@link #commit} throws a {@link RecordsNotTakenException}, and the log stays as it was.
         *
         * @param takenLength the {@link VectorLog#length} up to which the log was read
         */
        public Change remove(VectorLog log, long takenLength)
        {
            takenLogs.put(log, takenLength);
            return this;
        }

        /**
         * Removes a log that is {@link FileState#LOST}, or that is given up while it is {@link FileState#UNREADABLE}, and
         * its records with it.
         */
        public Change removeLost(VectorLog log)
        {
            lostLogs.add(log);
            return this;
        }

        /** Removes everything that the manifest has when the change is committed, with the records of every log. */
        public Change removeAll()
        {
            isEverythingRemoved = true;
            return this;
        }

        private List<SharedFiles> added()
        {
            List<SharedFiles> added = new ArrayList<>(addedCodebooks);
            added.addAll(addedSegments);
            added.addAll(addedLogs);
            return added;
        }

        /**
         * Writes the manifest, and puts the new {@link FileSet} in the place of the other. Then the caller's reference to
         * what was added is gone: the store has its own. The logs that are removed take no record from the start of the
         * method on, unless it fails before the change can be durable.
         *
         * @throws RecordsNotTakenException when a log that is removed has more records than were taken
         * @throws IOException when the change is not made, and can be tried again. When {@link VectorStoreFiles#failure}
         * gives the same exception it is not known whether a restart will find it. The files of both versions stay, and
         * the logs that only one of them has take no record, until a later change succeeds. What this change adds can be
         * added to that one; the caller releases what it does not add
         */
        public void commit() throws IOException
        {
            VectorStoreFiles.this.commit(this);
        }
    }

    /**
     * @return why it is not known which manifest a restart would find, {@code null} when it is. The next change that
     * succeeds, also an empty one, ends this
     */
    @Nullable
    public synchronized Throwable failure()
    {
        return failure;
    }

    private static <T extends SharedFiles> void put(Map<Long, T> files, long number, T added)
    {
        if (files.put(number, added) != null)
            throw new IllegalArgumentException("Two files have the same number " + number);
    }

    /** A segment made from another one has some of its files, which can be gone by now, and knows its damage. */
    private void checkReplaces(VectorSegment added)
    {
        List<Path> shared = new ArrayList<>(added.paths());
        shared.removeAll(added.ownPaths());
        if (shared.isEmpty())
            return;
        for (VectorSegment segment : current.segments())
        {
            if (segment.number() == added.number() && segment.paths().containsAll(shared)
                && added.entry.damaged.containsAll(segment.entry.damaged)
                && added.entry.unnamed.containsAll(segment.entry.unnamed))
                return;
        }
        throw new IllegalArgumentException("Segment " + added.number() + " was made from one that " + directory.path
                                           + " does not have any more");
    }

    /** @return the set after the change, with a reference for the store */
    private FileSet changed(Change change)
    {
        for (SharedFiles files : change.added())
        {
            if (files.directory != directory)
                throw new IllegalArgumentException(files.paths() + " are not files of " + directory.path);
            if (files.listing() != Listing.NEW && files.listing() != Listing.DOUBTFUL)
                throw new IllegalArgumentException(files.paths() + " were added already");
        }
        for (VectorSegment segment : change.addedSegments)
            checkReplaces(segment);
        for (SharedFiles files : change.added())
        {
            if (directory.isAnyUnwanted(files.paths()))
                throw new IllegalArgumentException(files.paths() + " are being deleted");
        }
        Map<Long, Codebook> codebooks = new TreeMap<>();
        Map<Long, VectorSegment> segments = new TreeMap<>();
        Map<Long, VectorLog> logs = new TreeMap<>();
        Set<Long> missing = new HashSet<>(change.removed);
        Set<VectorLog> removedLogs = Collections.newSetFromMap(new IdentityHashMap<>());
        removedLogs.addAll(change.takenLogs.keySet());
        for (VectorLog log : change.lostLogs)
        {
            if (log.state() == FileState.READY)
                throw new IllegalArgumentException(log.path() + " is not lost");
            removedLogs.add(log);
        }
        for (Codebook codebook : current.codebooks())
        {
            if (!missing.remove(codebook.number()) && !change.isEverythingRemoved)
                codebooks.put(codebook.number(), codebook);
        }
        for (VectorSegment segment : current.segments())
        {
            if (!missing.remove(segment.number()) && !change.isEverythingRemoved)
                segments.put(segment.number(), segment);
        }
        for (VectorLog log : current.logs())
        {
            if (missing.contains(log.number()))
                throw new IllegalArgumentException(log.path() + " is removed without the length that was taken from it");
            if (!removedLogs.remove(log) && !change.isEverythingRemoved)
                logs.put(log.number(), log);
        }
        for (VectorLog log : removedLogs)
            missing.add(log.number());
        if (!missing.isEmpty())
            throw new IllegalArgumentException("The vector store " + directory.path + " has no files " + missing);
        for (Codebook codebook : change.addedCodebooks)
            put(codebooks, codebook.number(), codebook);
        for (VectorSegment segment : change.addedSegments)
            put(segments, segment.number(), segment);
        for (VectorLog log : change.addedLogs)
            put(logs, log.number(), log);

        // a version number is never used twice: a file that could not be synced is not written again
        Manifest manifest = manifest(nextVersion++, codebooks.values(), segments.values(), logs.values());
        return new FileSet(directory, manifest, segments.values(), logs.values(), codebooks.values());
    }

    private Manifest manifest(long version, Collection<Codebook> codebooks, Collection<VectorSegment> segments,
                              Collection<VectorLog> logs)
    {
        List<Codebook.Entry> codebookEntries = new ArrayList<>();
        for (Codebook codebook : codebooks)
            codebookEntries.add(codebook.entry);
        List<SegmentEntry> segmentEntries = new ArrayList<>();
        for (VectorSegment segment : segments)
            segmentEntries.add(segment.entry);
        List<VectorLog.Entry> logEntries = new ArrayList<>();
        for (VectorLog log : logs)
            logEntries.add(log.entry);
        Manifest manifest = new Manifest(version, bootCounter, directory.dimension, nextFile, codebookEntries, segmentEntries,
                                         logEntries);
        String contradiction = manifest.contradiction();
        if (contradiction != null)
            throw new IllegalArgumentException("The vector store " + directory.path + ": " + contradiction);
        return manifest;
    }

    /** Called when the logs take no more records. */
    private static void checkTaken(Map<VectorLog, Long> takenLogs) throws RecordsNotTakenException
    {
        for (Map.Entry<VectorLog, Long> taken : takenLogs.entrySet())
        {
            VectorLog log = taken.getKey();
            if (log.length() != taken.getValue())
                throw new RecordsNotTakenException(log.path() + " has " + log.length() + " bytes, and "
                                                   + taken.getValue() + " were taken");
        }
    }

    private void commit(Change change) throws IOException
    {
        FileSet old;
        List<Path> unlisted;
        synchronized (this)
        {
            awaitAction();
            old = current;
            unlisted = replace(old, change);
        }
        // not under the monitor: the executor can run what follows the last release on this thread
        for (SharedFiles files : change.added())
            files.release();
        old.releaseReplaced();
        // what remains is only a matter of space
        directory.delete(unlisted);
    }

    /** @return the files that only earlier versions have */
    private List<Path> replace(FileSet old, Change change) throws IOException
    {
        checkUsable();
        ReadFile.checkNotInterrupted();
        FileSet next = changed(change);
        List<VectorLog> stopped = new ArrayList<>();
        try
        {
            for (VectorLog log : old.logs())
            {
                if (log.listing() == Listing.LISTED && !next.logs().contains(log))
                {
                    log.setListing(Listing.DOUBTFUL);
                    stopped.add(log);
                }
            }
            checkTaken(change.takenLogs);
            writeCopies(directory, next.manifest);
        }
        catch (IOException | RuntimeException | Error e)
        {
            // a restart finds what it found before
            for (VectorLog log : stopped)
                log.setListing(Listing.LISTED);
            next.release();
            throw e;
        }
        try
        {
            publishCopies(directory, next.version());
        }
        catch (IOException | RuntimeException | Error e)
        {
            failure = e;
            versionsInDoubt.add(next.version());
            for (SharedFiles files : change.added())
            {
                files.setListing(Listing.DOUBTFUL);
                inDoubt.add(files);
            }
            next.release();
            throw e;
        }
        current = next;
        return settle(old, next);
    }

    /**
     * The new version is durable: nothing is in doubt any more.
     *
     * @return the files that only earlier versions have
     */
    private List<Path> settle(FileSet old, FileSet next)
    {
        Set<SharedFiles> listed = Collections.newSetFromMap(new IdentityHashMap<>());
        Set<Path> listedPaths = new HashSet<>();
        for (SharedFiles files : next.all())
        {
            listed.add(files);
            listedPaths.addAll(files.paths());
            files.setListing(Listing.LISTED);
        }
        List<Path> unlisted = new ArrayList<>(directory.copies(Kind.MANIFEST, old.version()));
        for (long version : versionsInDoubt)
            unlisted.addAll(directory.copies(Kind.MANIFEST, version));
        for (SharedFiles files : old.all())
        {
            if (!listed.contains(files))
                files.setListing(Listing.REMOVED);
            for (Path path : files.paths())
            {
                if (!listedPaths.contains(path))
                    unlisted.add(path);
            }
        }
        for (SharedFiles files : inDoubt)
        {
            if (!listed.contains(files))
                files.notListed();
        }
        failure = null;
        versionsInDoubt.clear();
        inDoubt.clear();
        return unlisted;
    }

    /** Writes and syncs both copies under temporary names. After a failure there is none. */
    private static void writeCopies(StoreDirectory directory, Manifest manifest) throws IOException
    {
        List<Path> copies = directory.copies(Kind.MANIFEST, manifest.version);
        try
        {
            for (Path copy : copies)
                manifest.write(StoreDirectory.temporary(copy), directory.id);
        }
        catch (IOException | RuntimeException | Error e)
        {
            for (Path copy : copies)
                SharedFiles.delete(StoreDirectory.temporary(copy));
            throw e;
        }
    }

    /** After a failure, a restart can find the version or not. */
    private static void publishCopies(StoreDirectory directory, long version) throws IOException
    {
        List<Path> copies = directory.copies(Kind.MANIFEST, version);
        try
        {
            for (Path copy : copies)
                Files.move(StoreDirectory.temporary(copy), copy, StandardCopyOption.ATOMIC_MOVE);
        }
        finally
        {
            // what was not renamed
            for (Path copy : copies)
                SharedFiles.delete(StoreDirectory.temporary(copy));
        }
        VectorFiles.syncDirectory(directory.path);
    }

    /**
     * Opens again what could not be read, and puts a new {@link FileSet} in the place of the other. A log has to be
     * replayed, from the start.
     *
     * @return whether everything can be read, or is known to be damaged
     */
    public boolean retryUnreadable() throws IOException
    {
        FileSet old;
        List<VectorSegment> openedSegments = new ArrayList<>();
        synchronized (this)
        {
            old = current;
            if (!openUnreadable(old, openedSegments))
                return true;
        }
        old.releaseReplaced();
        loadInMemory(openedSegments);
        return !hasUnreadable(current);
    }

    private static boolean hasUnreadable(FileSet set)
    {
        for (SharedFiles files : set.all())
        {
            if (files.state() == FileState.UNREADABLE)
                return true;
        }
        return false;
    }

    /** @return whether there is another set now */
    private boolean openUnreadable(FileSet old, List<VectorSegment> openedSegments) throws IOException
    {
        checkUsable();
        ReadFile.checkNotInterrupted();
        if (!hasUnreadable(old))
            return false;

        List<SharedFiles> opened = new ArrayList<>();
        try
        {
            Map<Long, Codebook> codebooks = new TreeMap<>();
            for (Codebook codebook : old.codebooks())
                codebooks.put(codebook.number(), codebook.state() != FileState.UNREADABLE
                                                 ? codebook
                                                 : opened(Codebook.open(directory, codebook.entry, codebook.listing()), opened));
            List<VectorSegment> segments = new ArrayList<>();
            for (VectorSegment segment : old.segments())
            {
                if (segment.state() == FileState.UNREADABLE)
                {
                    segment = opened(VectorSegment.open(directory, segment.entry, codebooks.get(segment.entry.codebook),
                                                        segment.listing(), null), opened);
                    openedSegments.add(segment);
                }
                segments.add(segment);
            }
            List<VectorLog> logs = new ArrayList<>();
            for (VectorLog log : old.logs())
                logs.add(log.state() != FileState.UNREADABLE ? log : opened(VectorLog.open(directory, log.entry, log.listing()), opened));
            current = new FileSet(directory, old.manifest, segments, logs, codebooks.values());
        }
        finally
        {
            for (SharedFiles files : opened)
                files.release();
        }
        return true;
    }

    /**
     * Releases the files. They are closed once nobody uses them, and not deleted. Unsynced records of a log are only
     * as durable as the operating system makes them.
     * <p>
     * Whoever writes a segment, new codes, a log or a codebook ends before this. One that does not fails, and leaves its
     * files to the next opening of the store.
     */
    @Override
    public void close()
    {
        synchronized (this)
        {
            awaitAction();
            if (directory.isClosed())
                return;
            directory.close();
        }
        current.releaseReplaced();
    }
}
