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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.NotDirectoryException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Makes {@link InMemoryShardEngine}s. The documents of a commit are kept by this object, under an id that is the
 * content of the only file of the commit. So a directory can be copied, linked, damaged or deleted like that of a real
 * shard, and be opened by this object only. As for a real shard, the files are to be copied or linked while the commit
 * is pinned, or while the shard is closed: the documents of other commits are dropped with their file.
 */
public class InMemoryShards implements ShardEngine.Factory
{
    /** The content of a commit file that stands for one written by a later version. */
    static final String LATER_VERSION = "later version";

    private static final String FILE_PREFIX = "commit_";

    /** The order of the documents of a shard. */
    static final Comparator<DocumentKey> TOKEN_ORDER = Comparator.comparingLong(DocumentKey::token)
                                                                 .thenComparing(DocumentKey::key);

    static class Commit
    {
        final CommitData data;
        final NavigableMap<DocumentKey, DocumentDescription> documents;
        final Map<String, FieldType> fieldTypes;
        final String id = UUID.randomUUID().toString();
        /** The files may have been copied, so the documents are needed also when they are deleted here. */
        volatile boolean mayBeCopied;

        Commit(CommitData data, Map<DocumentKey, DocumentDescription> documents, Map<String, FieldType> fieldTypes)
        {
            this.data = data;
            this.documents = copy(documents);
            this.fieldTypes = new HashMap<>(fieldTypes);
        }
    }

    final EngineSettings settings;
    final IoListener listener;
    final MergeExecutor merges;
    private final Map<String, Commit> commits = new HashMap<>();
    private final Set<Path> open = new HashSet<>();

    /**
     * @param merges it has to end a merge before it returns from {@link MergeExecutor#submit}
     */
    public InMemoryShards(EngineSettings settings, IoListener listener, InMemoryMergeExecutor merges)
    {
        this.settings = settings;
        this.listener = listener;
        this.merges = merges;
    }

    static NavigableMap<DocumentKey, DocumentDescription> copy(Map<DocumentKey, DocumentDescription> documents)
    {
        NavigableMap<DocumentKey, DocumentDescription> copy = new TreeMap<>(TOKEN_ORDER);
        copy.putAll(documents);
        return Collections.unmodifiableNavigableMap(copy);
    }

    @Override
    public InMemoryShardEngine create(Path directory, CommitData data, ShardRole role) throws IOException
    {
        return create(directory, new Commit(data, Map.of(), Map.of()), role);
    }

    synchronized InMemoryShardEngine create(Path directory, Commit first, ShardRole role) throws IOException
    {
        Files.createDirectories(directory);
        try (Stream<Path> files = Files.list(directory))
        {
            if (files.findAny().isPresent())
                throw new IOException(directory + " is not empty");
        }
        lock(directory);
        write(directory, 1, first);
        first.mayBeCopied = true;
        return new InMemoryShardEngine(this, directory, 1, first, role);
    }

    @Override
    public synchronized InMemoryShardEngine open(Path directory, ShardRole role) throws IOException
    {
        List<Long> generations = generations(directory);
        Commit last = readLast(directory, generations);
        lock(directory);
        for (long generation : generations.subList(0, generations.size() - 1))
            Files.deleteIfExists(file(directory, generation));
        last.mayBeCopied = true;
        InMemoryShardEngine engine = new InMemoryShardEngine(this, directory, generations.get(generations.size() - 1),
                                                             last, role);
        engine.maybeMerge();
        return engine;
    }

    @Override
    public CommitData readLastCommit(Path directory) throws IOException
    {
        return readLast(directory).data;
    }

    synchronized Commit readLast(Path directory) throws IOException
    {
        return readLast(directory, generations(directory));
    }

    private Commit readLast(Path directory, List<Long> generations) throws IOException
    {
        if (generations.isEmpty())
            throw new EngineFailedException(directory + " has no commit", EngineFailedException.Reason.CORRUPT, null);
        Path file = file(directory, generations.get(generations.size() - 1));
        String id = Files.readString(file, StandardCharsets.ISO_8859_1);
        if (id.equals(LATER_VERSION))
            throw new EngineFailedException(file + " is of a later version",
                                            EngineFailedException.Reason.UNSUPPORTED_FORMAT, null);
        Commit commit = commits.get(id);
        if (commit == null)
            throw new EngineFailedException(file + " is damaged", EngineFailedException.Reason.CORRUPT, null);
        return commit;
    }

    static boolean isDamaged(Path file, Commit commit) throws IOException
    {
        return !Files.exists(file) || !Files.readString(file, StandardCharsets.ISO_8859_1).equals(commit.id);
    }

    /** The number of commits whose documents are kept. */
    synchronized int keptCommits()
    {
        return commits.size();
    }

    private static List<Long> generations(Path directory) throws IOException
    {
        try (Stream<Path> files = Files.list(directory))
        {
            return files.map(file -> file.getFileName().toString())
                        .filter(name -> name.startsWith(FILE_PREFIX))
                        .map(name -> Long.parseLong(name.substring(FILE_PREFIX.length())))
                        .sorted()
                        .collect(Collectors.toCollection(ArrayList::new));
        }
        catch (NoSuchFileException | NotDirectoryException e)
        {
            return List.of();
        }
    }

    synchronized void write(Path directory, long generation, Commit commit) throws IOException
    {
        commits.put(commit.id, commit);
        Files.writeString(file(directory, generation), commit.id, StandardCharsets.ISO_8859_1);
        listener.onCompletedIo(directory);
    }

    synchronized void delete(Path directory, long generation, Commit commit) throws IOException
    {
        Files.deleteIfExists(file(directory, generation));
        if (!commit.mayBeCopied)
            commits.remove(commit.id);
    }

    static Path file(Path directory, long generation)
    {
        return directory.resolve(FILE_PREFIX + generation);
    }

    private void lock(Path directory) throws IOException
    {
        if (!open.add(directory.toAbsolutePath().normalize()))
            throw new IOException(directory + " is open");
    }

    synchronized void unlock(Path directory)
    {
        open.remove(directory.toAbsolutePath().normalize());
    }

    synchronized boolean isOpen(Path directory)
    {
        return open.contains(directory.toAbsolutePath().normalize());
    }
}
