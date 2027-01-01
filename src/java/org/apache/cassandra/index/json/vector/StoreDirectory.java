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

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import io.github.jbellis.jvector.vector.VectorSimilarityFunction;

import org.apache.cassandra.index.json.vector.VectorFileHeader.Kind;

/**
 * The directory of one incarnation of a store, the names of its files, and what every vector in it has in common. A
 * name is the kind of the file and its number: {@code ids-12}. The files of a segment have the same number, but for new
 * codes that it got later. The second copy of a manifest or a codebook has {@value #COPY_SUFFIX} behind its name.
 */
final class StoreDirectory
{
    private static final String COPY_SUFFIX = ".copy";
    private static final String TEMPORARY_SUFFIX = ".tmp";
    private static final Pattern FILE_NAME = filePattern();

    final Path path;
    final StoreId id;
    final int dimension;
    final VectorSimilarityFunction similarity;
    final StoredVectors vectors;
    final MemoryLocker locker;
    /** Closes, unlocks and deletes what searches have used, which can take long. */
    final Executor cleaner;
    /** Reads the files of an opened store into memory, which takes longer. */
    final Executor loader;

    /** What searches and recent graphs of the store have allocated outside the heap. */
    final AtomicLong nativeBytes = new AtomicLong();

    /** How many objects have each file open. */
    private final Map<Path, Integer> users = new HashMap<>();
    /** What is deleted when the last of them closes it. */
    private final Set<Path> unwanted = new HashSet<>();
    private volatile boolean isClosed;
    /** The sets of files that the store does not have any more, and that somebody still holds. */
    final Set<FileSet> replacedSets = ConcurrentHashMap.newKeySet();

    StoreDirectory(Path path, StoreId id, int dimension, VectorSimilarityFunction similarity, MemoryLocker locker,
                   Executor cleaner, Executor loader)
    {
        this.path = path;
        this.id = id;
        this.dimension = dimension;
        this.similarity = similarity;
        this.vectors = new StoredVectors(dimension);
        this.locker = locker;
        this.cleaner = cleaner;
        this.loader = loader;
    }

    boolean isClosed()
    {
        return isClosed;
    }

    void checkUsable()
    {
        if (isClosed)
            throw new IllegalStateException("The vector store " + path + " is closed");
    }

    /** From now on another opening of the store gives the numbers that no manifest has: see {@link #deleteNew}. */
    synchronized void close()
    {
        isClosed = true;
    }

    /** A file whose name is one that the store gives. */
    static final class Listed
    {
        final Path path;
        final Kind kind;
        final long number;
        final boolean isTemporary;

        private Listed(Path path, Kind kind, long number, boolean isTemporary)
        {
            this.path = path;
            this.kind = kind;
            this.number = number;
            this.isTemporary = isTemporary;
        }
    }

    private static Pattern filePattern()
    {
        StringBuilder names = new StringBuilder();
        for (Kind kind : Kind.values())
            names.append(names.length() == 0 ? "" : "|").append(name(kind));
        return Pattern.compile('(' + names.toString() + ")-([1-9]\\d{0,17})(" + Pattern.quote(COPY_SUFFIX) + ")?("
                               + Pattern.quote(TEMPORARY_SUFFIX) + ")?");
    }

    private static String name(Kind kind)
    {
        return kind.name().toLowerCase(Locale.ROOT);
    }

    Path file(Kind kind, long number)
    {
        return path.resolve(name(kind) + '-' + number);
    }

    /** @return the two files of a kind that is kept twice */
    List<Path> copies(Kind kind, long number)
    {
        return List.of(file(kind, number), path.resolve(name(kind) + '-' + number + COPY_SUFFIX));
    }

    static Path temporary(Path file)
    {
        return file.resolveSibling(file.getFileName() + TEMPORARY_SUFFIX);
    }

    /** @return the files of the store in the directory; any other file is not ours */
    List<Listed> list() throws IOException
    {
        List<Listed> files = new ArrayList<>();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(path))
        {
            for (Path file : stream)
            {
                Matcher matcher = FILE_NAME.matcher(file.getFileName().toString());
                if (matcher.matches())
                    files.add(new Listed(file, Kind.valueOf(matcher.group(1).toUpperCase(Locale.ROOT)),
                                         Long.parseLong(matcher.group(2)), matcher.group(4) != null));
            }
        }
        return files;
    }

    /** Opens a file for reading, and checks its header. */
    ReadFile open(Kind kind, long number) throws IOException
    {
        ReadFile file = new ReadFile(file(kind, number));
        try
        {
            VectorFileHeader.check(file, kind, id, number);
            return file;
        }
        catch (IOException | RuntimeException | Error e)
        {
            SharedFiles.close(file);
            throw e;
        }
    }

    /** Keeps the names of the files until {@link #closed}: see {@link ReadFile}. */
    synchronized void opened(Collection<Path> files)
    {
        for (Path file : files)
            users.merge(file, 1, Integer::sum);
    }

    void closed(Collection<Path> files)
    {
        List<Path> deleted = new ArrayList<>();
        synchronized (this)
        {
            for (Path file : files)
            {
                if (users.merge(file, -1, Integer::sum) == 0)
                {
                    users.remove(file);
                    if (unwanted.remove(file))
                        deleted.add(file);
                }
            }
        }
        for (Path file : deleted)
            SharedFiles.delete(file);
    }

    /**
     * @return whether a file that somebody has open is deleted after its last use
     */
    synchronized boolean isAnyUnwanted(Collection<Path> files)
    {
        for (Path file : files)
        {
            if (unwanted.contains(file))
                return true;
        }
        return false;
    }

    /** @return the bytes of the files that are deleted after their last use */
    long unwantedBytes() throws IOException
    {
        List<Path> files;
        synchronized (this)
        {
            files = new ArrayList<>(unwanted);
        }
        long bytes = 0;
        for (Path file : files)
        {
            try
            {
                bytes += Files.size(file);
            }
            catch (NoSuchFileException e)
            {
                // deleted meanwhile
            }
        }
        return bytes;
    }

    /**
     * Deletes files that the caller created and no manifest ever had. After {@link #close} they stay: another opening of
     * the store has deleted them already, or will, and can have files of its own with the same names.
     */
    synchronized void deleteNew(Collection<Path> files)
    {
        if (!isClosed)
            delete(files);
    }

    /** Deletes the files, each once nothing has it open any more. */
    void delete(Collection<Path> files)
    {
        for (Path file : files)
        {
            synchronized (this)
            {
                if (users.containsKey(file))
                {
                    unwanted.add(file);
                    continue;
                }
            }
            SharedFiles.delete(file);
        }
    }
}
