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
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

/**
 * The reference implementation of {@link ShardEngine}: sorted maps that are copied by every refresh and commit, and
 * searched from end to end. It is exact and slow, and serves the tests that need no real shard.
 * <p>
 * It is stricter than a real engine, so that these tests find the errors of the callers. It throws an
 * {@link AssertionError} for what the contract leaves to them: the type of a field, a key in two shards, two threads
 * that update one key, a range deletion beside another change, and vector fields to be copied for a key that was
 * changed since the last refresh. It throws an {@link IllegalStateException} for a call from the supplier of the commit
 * data.
 * <p>
 * Its segments exist in the {@link #statistics} only: a refresh, a commit or a full buffer adds one, and a merge, which
 * runs on the thread of the caller, leaves one.
 */
public class InMemoryShardEngine implements ShardEngine
{
    /** The largest term that the real engine can index. */
    static final int MAX_TERM_LENGTH = 32766;

    /** The most documents that the real engine can hold. */
    private static final long DOCUMENT_LIMIT = Integer.MAX_VALUE - 128;

    /** An assumption, for the tests that need a number. */
    private static final long READER_STATE_BYTES_PER_SEGMENT = 100_000;

    private final InMemoryShards shards;
    private final Path directory;
    private final CommitData openedCommit;

    private final NavigableMap<DocumentKey, DocumentDescription> documents = new TreeMap<>(InMemoryShards.TOKEN_ORDER);
    private final Map<String, FieldType> fieldTypes;
    private final Map<Long, Integer> pins = new HashMap<>();
    /** The keys replaced or removed by their caller since the last refresh. */
    private final Set<DocumentKey> changedKeys = new HashSet<>();
    private final Changes changes = new Changes();

    /** A merge is due above this number of segments. */
    private static final int MERGED_SEGMENTS = 10;

    private final List<Long> segmentBytes = new ArrayList<>();
    /** The size of the segments that a split gave and that have not been merged since. */
    private long bytesFromSplit;
    private volatile Merge pendingMerge;
    private long visibleTombstones;
    private long segmentDocuments;
    private long removedDocuments;
    private long bufferedDocuments;
    private long bufferedBytes;
    private volatile Supplier<ShardStatistics> statistics;
    private volatile ShardRole role;

    private NavigableMap<DocumentKey, DocumentDescription> visible;
    private InMemoryShards.Commit lastCommit;
    private long generation;
    private long sequence;
    private long refreshedSequence;
    /** Whether a merge has ended since the last refresh. */
    private volatile boolean merged;
    private long committedSequence;
    private volatile boolean closed;
    private boolean committing;
    // read without the lock, so that a commit that is running does not delay it
    private volatile EngineFailedException failure;

    InMemoryShardEngine(InMemoryShards shards, Path directory, long generation, InMemoryShards.Commit commit,
                        ShardRole role)
    {
        this.shards = shards;
        this.directory = directory;
        this.generation = generation;
        this.lastCommit = commit;
        this.openedCommit = commit.data;
        this.visible = commit.documents;
        this.documents.putAll(commit.documents);
        this.fieldTypes = new HashMap<>(commit.fieldTypes);
        this.role = role;
        this.visibleTombstones = countTombstones(visible);
        rewriteSegments();
    }

    /**
     * Makes the documents that a split left out take space, as they do in the files that are shared.
     */
    synchronized void keepSegmentsOfSplitShard(long splitBytes, long leftOut)
    {
        bytesFromSplit = splitBytes;
        segmentBytes.clear();
        segmentBytes.add(splitBytes);
        segmentDocuments += leftOut;
        removedDocuments = leftOut;
        updateStatistics();
    }

    private static long countTombstones(Map<DocumentKey, DocumentDescription> documents)
    {
        return documents.values().stream().filter(DocumentDescription::isTombstone).count();
    }

    /**
     * Makes the engine fail, as a write, a commit or a merge that did not end would do.
     */
    public void fail(EngineFailedException.Reason reason, Throwable cause)
    {
        fail(new EngineFailedException("Failed by a test", reason, cause));
    }

    private void fail(EngineFailedException e)
    {
        failure = e;
        stopPendingMerge();
    }

    private void stopPendingMerge()
    {
        Merge merge = pendingMerge;
        if (merge != null)
            merge.stop();
    }

    private void checkUsable() throws EngineFailedException
    {
        if (committing)
            throw new IllegalStateException("The supplier of the commit data calls the engine");
        if (closed)
            throw new IllegalStateException(directory + " is closed");
        if (failure != null)
            throw failure;
    }

    private void checkCanChange() throws EngineFailedException
    {
        checkUsable();
        if (Thread.currentThread().isInterrupted())
            throw new OperationStoppedException();
    }

    @Override
    public AppliedBatch apply(List<DocumentUpdate> updates) throws IOException
    {
        Set<DocumentKey> keys = new HashSet<>();
        for (DocumentUpdate update : updates)
            keys.add(update.key());
        try (Changes.Change ignored = changes.update(keys))
        {
            return applyLocked(updates);
        }
    }

    private synchronized AppliedBatch applyLocked(List<DocumentUpdate> updates) throws IOException
    {
        checkCanChange();
        List<AppliedBatch.Rejection> rejections = new ArrayList<>();
        for (DocumentUpdate update : updates)
        {
            try
            {
                apply(update);
                sequence++;
            }
            catch (IllegalArgumentException e)
            {
                rejections.add(new AppliedBatch.Rejection(update, e));
            }
        }
        if (bufferedBytes > shards.settings.maxBufferedBytes())
            writeSegment();
        updateStatistics();
        return new AppliedBatch(sequence, rejections);
    }

    private void apply(DocumentUpdate update)
    {
        DocumentDescription document = update.document();
        if (document == null)
        {
            documents.remove(update.key());
            changedKeys.add(update.key());
            return;
        }
        if (update.kind() == DocumentUpdate.Kind.REPLACE_KEEPING_VECTORS)
        {
            if (changedKeys.contains(update.key()))
                throw new AssertionError(update + ": the key was changed since the last refresh");
            document = withVectorsOf(visible.get(update.key()), document);
        }

        if (update.kind() == DocumentUpdate.Kind.ADD && documents.containsKey(update.key()))
            throw new AssertionError(update + ": the key has a document");
        checkLength(document.key().term());
        for (FieldValue value : document.values())
            checkLength(value);
        for (FieldValue value : document.values())
            checkType(value.field());
        documents.put(document.key(), document);
        if (update.kind() != DocumentUpdate.Kind.REPLACE_KEEPING_VECTORS)
            changedKeys.add(update.key());
        bufferedDocuments++;
        bufferedBytes += size(document);
    }

    private static long size(DocumentDescription document)
    {
        long size = document.key().key().length() + document.key().term().length() + Long.BYTES;
        for (FieldValue value : document.values())
        {
            size += value.field().name().length();
            switch (value.field().type().values)
            {
                case LONG:
                case INT:
                case DOUBLE:
                    size += Long.BYTES;
                    break;
                case TOKENS:
                    for (TextToken token : value.tokens())
                        size += token.term().length() + Integer.BYTES;
                    break;
                default:
                    size += value.bytesValue().length();
            }
        }
        return size;
    }

    private void writeSegment()
    {
        if (bufferedDocuments > 0)
            segmentBytes.add(bufferedBytes);
        segmentDocuments += bufferedDocuments;
        bufferedDocuments = 0;
        bufferedBytes = 0;
    }

    private static long size(Collection<DocumentDescription> documents)
    {
        long size = 0;
        for (DocumentDescription document : documents)
            size += size(document);
        return size;
    }

    private void rewriteSegments()
    {
        bytesFromSplit = 0;
        segmentBytes.clear();
        if (!documents.isEmpty())
            segmentBytes.add(size(documents.values()));
        segmentDocuments = documents.size();
        removedDocuments = 0;
        bufferedDocuments = 0;
        bufferedBytes = 0;
        updateStatistics();
    }

    private void updateStatistics()
    {
        long tombstones = visibleTombstones;
        long live = visible.size() - tombstones;
        long removed = removedDocuments;
        long held = segmentDocuments + bufferedDocuments;
        long buffered = bufferedBytes;
        List<Long> segments = List.copyOf(segmentBytes);
        // the setting is read when the statistics are asked for
        statistics = () -> statistics(live, tombstones, removed, held, segments, buffered);
    }

    private ShardStatistics statistics(long live, long tombstones, long removed, long held, List<Long> segments,
                                       long buffered)
    {
        long[] sizes = new long[segments.size()];
        for (int i = 0; i < sizes.length; i++)
            sizes[i] = segments.get(i);
        // the same backlog as the engine of the index: the excess over what its merge policy allows
        long[] backlog = ShardMergePolicy.backlog(sizes, shards.settings.maxSegmentBytes());
        return new ShardStatistics.Builder()
                   .liveDocuments(live)
                   .tombstones(tombstones)
                   .removedDocuments(removed)
                   .heldDocuments(held)
                   .documentLimit(DOCUMENT_LIMIT)
                   .segments(segments.size())
                   .diskBytes(segments.stream().mapToLong(bytes -> bytes).sum())
                   .backlogSegments(backlog[0])
                   .backlogBytes(backlog[1])
                   .readerStateBytes(segments.size() * READER_STATE_BYTES_PER_SEGMENT)
                   .liveDocsBytes(removed == 0 ? 0 : held / Byte.SIZE + 1)
                   .bufferedBytes(buffered)
                   .build();
    }

    private static DocumentDescription withVectorsOf(@Nullable DocumentDescription replaced,
                                                     DocumentDescription document)
    {
        if (replaced == null)
            return document;

        Set<String> kept = new HashSet<>();
        for (FieldValue value : replaced.values())
        {
            String name = value.field().name();
            if (name.startsWith(FieldDescription.VECTOR_ID_PREFIX))
                kept.add(name.substring(FieldDescription.VECTOR_ID_PREFIX.length()));
        }
        List<FieldValue> values = new ArrayList<>();
        for (FieldValue value : document.values())
        {
            if (!kept.contains(vectorIndex(value.field())))
                values.add(value);
        }
        for (FieldValue value : replaced.values())
        {
            if (kept.contains(vectorIndex(value.field())))
                values.add(value);
        }
        return document.isTombstone() ? DocumentDescription.tombstone(document.key(), values)
                                      : DocumentDescription.document(document.key(), values);
    }

    /**
     * @return the nonce in the name of a vector field, an empty string for another field
     */
    private static String vectorIndex(FieldDescription field)
    {
        for (String prefix : List.of(FieldDescription.VECTOR_ID_PREFIX, FieldDescription.VECTOR_HASH_PREFIX))
        {
            if (field.name().startsWith(prefix))
                return field.name().substring(prefix.length());
        }
        return "";
    }

    private void checkType(FieldDescription field)
    {
        FieldType known = fieldTypes.putIfAbsent(field.name(), field.type());
        if (known != null && known != field.type())
            throw new AssertionError("Field " + field + " has type " + known + ", not " + field.type());
    }

    private static void checkLength(FieldValue value)
    {
        FieldDescription field = value.field();
        if (field.type() == FieldType.TEXT || field.type() == FieldType.TEXT_WITHOUT_NORMS)
        {
            for (TextToken token : value.tokens())
                checkLength(token.term());
        }
        else if (field.type().hasTerms() || field.type() == FieldType.BYTES_VALUES)
        {
            checkLength(value.bytesValue());
        }
    }

    private static void checkLength(Bytes term)
    {
        if (term.length() > MAX_TERM_LENGTH)
            throw new IllegalArgumentException("A term of " + term.length() + " bytes");
    }

    @Override
    public long deleteTokens(TokenIntervals tokens) throws IOException
    {
        try (Changes.Change ignored = changes.exclusive())
        {
            return deleteTokensLocked(tokens);
        }
    }

    private synchronized long deleteTokensLocked(TokenIntervals tokens) throws IOException
    {
        checkCanChange();
        remove(key -> tokens.contains(key.token()));
        return ++sequence;
    }

    @Override
    public long deleteMatching(QueryDescription query) throws IOException
    {
        try (Changes.Change ignored = changes.update(Set.of()))
        {
            return deleteMatchingLocked(query);
        }
    }

    private synchronized long deleteMatchingLocked(QueryDescription query) throws IOException
    {
        checkCanChange();
        documents.values().removeIf(document -> InMemoryShardReader.matches(query, document));
        return ++sequence;
    }

    @Override
    public long deleteAll() throws IOException
    {
        try (Changes.Change ignored = changes.exclusive())
        {
            return deleteAllLocked();
        }
    }

    private synchronized long deleteAllLocked() throws IOException
    {
        checkCanChange();
        stopPendingMerge();
        remove(key -> true);
        fieldTypes.clear();
        rewriteSegments();
        return ++sequence;
    }

    private void remove(Predicate<DocumentKey> condition)
    {
        List<DocumentKey> removed = documents.keySet().stream().filter(condition).collect(Collectors.toList());
        changedKeys.addAll(removed);
        documents.keySet().removeAll(removed);
    }

    @Override
    public long addShards(Collection<Path> directories) throws IOException
    {
        try (Changes.Change ignored = changes.exclusive())
        {
            return addShardsLocked(directories);
        }
    }

    private synchronized long addShardsLocked(Collection<Path> directories) throws IOException
    {
        checkCanChange();
        Map<DocumentKey, DocumentDescription> added = new TreeMap<>(InMemoryShards.TOKEN_ORDER);
        Map<String, FieldType> types = new HashMap<>(fieldTypes);
        for (Path other : directories)
        {
            if (shards.isOpen(other))
                throw new IOException(other + " is open");
            InMemoryShards.Commit commit = shards.readLast(other);
            for (Map.Entry<String, FieldType> entry : commit.fieldTypes.entrySet())
            {
                FieldType known = types.put(entry.getKey(), entry.getValue());
                if (known != null && known != entry.getValue())
                    throw new AssertionError("Field " + entry.getKey() + " has another type in " + other);
            }
            for (DocumentDescription document : commit.documents.values())
            {
                if (documents.containsKey(document.key()) || added.put(document.key(), document) != null)
                    throw new AssertionError("Key " + document.key() + " is in two shards");
            }
        }
        documents.putAll(added);
        changedKeys.addAll(added.keySet());
        bufferedDocuments += added.size();
        bufferedBytes += size(added.values());
        writeSegment();
        updateStatistics();
        fieldTypes.putAll(types);
        return ++sequence;
    }

    @Override
    public List<ShardEngine> split(List<Part> parts) throws IOException
    {
        try (Changes.Change ignored = changes.exclusive())
        {
            return splitLocked(parts);
        }
    }

    private synchronized List<ShardEngine> splitLocked(List<Part> parts) throws IOException
    {
        checkCanChange();
        if (committedSequence != sequence)
            throw new IllegalStateException(directory + " has changes that are not committed");
        List<ShardEngine> engines = new ArrayList<>(parts.size());
        try
        {
            for (Part part : parts)
            {
                Map<DocumentKey, DocumentDescription> kept = new TreeMap<>(lastCommit.documents);
                kept.keySet().removeIf(key -> !part.tokens().contains(key.token()));
                InMemoryShards.Commit first = new InMemoryShards.Commit(part.data(), kept, lastCommit.fieldTypes);
                InMemoryShardEngine engine = shards.create(part.directory(), first, role);
                engine.keepSegmentsOfSplitShard(size(lastCommit.documents.values()),
                                                lastCommit.documents.size() - kept.size());
                engines.add(engine);
            }
            return engines;
        }
        catch (Throwable t)
        {
            for (ShardEngine engine : engines)
                engine.close();
            throw t;
        }
    }

    @Override
    public boolean refresh() throws IOException
    {
        if (!refreshLocked())
            return false;
        submitMergeIfDue();
        return true;
    }

    private synchronized boolean refreshLocked() throws IOException
    {
        checkCanChange();
        merged = false;
        if (refreshedSequence == sequence)
            return false;
        writeSegment();
        visible = InMemoryShards.copy(documents);
        visibleTombstones = countTombstones(visible);
        changedKeys.clear();
        removedDocuments = segmentDocuments - documents.size();
        refreshedSequence = sequence;
        updateStatistics();
        return true;
    }

    @Override
    public synchronized ShardReader acquireReader() throws IOException
    {
        checkUsable();
        return new InMemoryShardReader(visible);
    }

    @Override
    public long commit(Supplier<CommitData> data, CommitStep beforeDurable) throws IOException
    {
        long committed = commitLocked(data, beforeDurable);
        submitMergeIfDue();
        return committed;
    }

    private synchronized long commitLocked(Supplier<CommitData> data, CommitStep beforeDurable) throws IOException
    {
        checkCanChange();
        writeSegment();
        InMemoryShards.Commit commit = new InMemoryShards.Commit(askForData(data), documents, fieldTypes);
        try
        {
            beforeDurable.run();
        }
        catch (IOException | RuntimeException | Error e)
        {
            fail(EngineFailedException.Reason.FAILED, e);
            throw failure;
        }
        shards.write(directory, generation + 1, commit);
        InMemoryShards.Commit previous = lastCommit;
        generation++;
        lastCommit = commit;
        committedSequence = sequence;
        updateStatistics();
        if (!pins.containsKey(generation - 1))
            shards.delete(directory, generation - 1, previous);
        return sequence;
    }

    private CommitData askForData(Supplier<CommitData> data)
    {
        committing = true;
        try
        {
            return data.get();
        }
        finally
        {
            committing = false;
        }
    }

    @Override
    public CommitData openedCommit()
    {
        return openedCommit;
    }

    @Override
    public synchronized PinnedCommit pinLastCommit() throws IOException
    {
        checkUsable();
        pins.merge(generation, 1, Integer::sum);
        lastCommit.mayBeCopied = true;
        return new Pin(generation, lastCommit);
    }

    private synchronized void unpin(long pinned, InMemoryShards.Commit commit) throws IOException
    {
        if (pins.computeIfPresent(pinned, (ignored, count) -> count == 1 ? null : count - 1) == null
            && pinned != generation && !closed && failure == null)
            shards.delete(directory, pinned, commit);
    }

    @Override
    public void maybeMerge() throws IOException
    {
        synchronized (this)
        {
            checkUsable();
        }
        submitMergeIfDue();
    }

    private void submitMergeIfDue()
    {
        Merge merge;
        synchronized (this)
        {
            if (closed || failure != null || pendingMerge != null)
                return;
            long removed = segmentDocuments + bufferedDocuments - documents.size();
            long allowed = (segmentDocuments + bufferedDocuments) * shards.settings.deletesPercentAllowed() / 100;
            if (segmentBytes.size() <= MERGED_SEGMENTS && removed <= allowed)
                return;
            long bytes = segmentBytes.stream().mapToLong(segment -> segment).sum();
            boolean live = role == ShardRole.SERVING && bytesFromSplit <= bytes / 2;
            merge = newMerge(live ? MergeTask.Kind.LIVE : MergeTask.Kind.BACKGROUND);
        }
        shards.merges.submit(merge);
    }

    private Merge newMerge(MergeTask.Kind kind)
    {
        pendingMerge = new Merge(kind, size(documents.values()));
        return pendingMerge;
    }

    @Override
    public boolean hasPendingMerges()
    {
        return pendingMerge != null && !closed && failure == null;
    }

    @Override
    public boolean mergedSinceRefresh()
    {
        return merged && !closed && failure == null;
    }

    @Override
    public void expungeDeletes(BooleanSupplier stopped) throws IOException
    {
        Merge merge;
        synchronized (this)
        {
            checkCanChange();
            if (stopped.getAsBoolean())
                throw new OperationStoppedException();
            if (segmentDocuments + bufferedDocuments == documents.size())
                return;
            merge = newMerge(MergeTask.Kind.BACKGROUND);
        }
        shards.merges.submit(merge);
        synchronized (this)
        {
            checkUsable();
        }
        if (merge.isStopped())
            throw new OperationStoppedException();
    }

    @Override
    public ShardStatistics statistics()
    {
        return statistics.get();
    }

    @Override
    public ShardRole role()
    {
        return role;
    }

    @Override
    public void setRole(ShardRole role)
    {
        this.role = role;
    }

    @Override
    public EngineFailedException failure()
    {
        return failure;
    }

    @Override
    public void close()
    {
        stopPendingMerge();
        synchronized (this)
        {
            if (closed)
                return;
            closed = true;
            shards.unlock(directory);
        }
    }

    /**
     * Merges all the segments into one.
     */
    private class Merge implements MergeTask
    {
        private final Kind kind;
        private final long estimatedBytes;
        private volatile long writtenBytes;
        private volatile boolean stopped;
        private volatile boolean ended;

        private Merge(Kind kind, long estimatedBytes)
        {
            this.kind = kind;
            this.estimatedBytes = estimatedBytes;
        }

        @Override
        public Path shardDirectory()
        {
            return directory;
        }

        @Override
        public String tableName()
        {
            return shards.settings.tableName();
        }

        @Override
        public Kind kind()
        {
            return kind;
        }

        @Override
        public long estimatedBytes()
        {
            return estimatedBytes;
        }

        @Override
        public long writtenBytes()
        {
            return writtenBytes;
        }

        @Override
        public long backlogSegments()
        {
            return statistics().backlogSegments();
        }

        @Override
        public void run(MergeThrottle throttle)
        {
            if (Thread.currentThread().isInterrupted())
                stop();
            if (stopped)
                return;
            throttle.beforeWrite(estimatedBytes);
            synchronized (InMemoryShardEngine.this)
            {
                if (!stopped && !closed && failure == null)
                {
                    rewriteSegments();
                    shards.listener.onCompletedIo(directory);
                    writtenBytes = estimatedBytes;
                    ended = true;
                    merged = true;
                }
                pendingMerge = null;
            }
        }

        /**
         * It takes no lock of the engine, so that it does not wait.
         */
        @Override
        public void stop()
        {
            if (ended)
                return;
            stopped = true;
            if (pendingMerge == this)
                pendingMerge = null;
        }

        @Override
        public boolean isStopped()
        {
            return stopped;
        }
    }

    /**
     * The changes that threads are making, those that wait for the lock of the engine included.
     */
    private static class Changes
    {
        private interface Change extends AutoCloseable
        {
            @Override
            void close();
        }

        private final Set<DocumentKey> updatedKeys = new HashSet<>();
        private int running;
        private boolean exclusive;

        private synchronized Change update(Set<DocumentKey> keys)
        {
            if (exclusive)
                throw new AssertionError("An update beside a change of the whole shard");
            if (!Collections.disjoint(updatedKeys, keys))
                throw new AssertionError("Two threads update one key");
            updatedKeys.addAll(keys);
            running++;
            return () -> endUpdate(keys);
        }

        private synchronized void endUpdate(Set<DocumentKey> keys)
        {
            updatedKeys.removeAll(keys);
            running--;
        }

        private synchronized Change exclusive()
        {
            if (exclusive || running > 0)
                throw new AssertionError("A change of the whole shard beside another change");
            exclusive = true;
            return this::endExclusive;
        }

        private synchronized void endExclusive()
        {
            exclusive = false;
        }
    }

    private class Pin implements PinnedCommit
    {
        private final long pinned;
        private final InMemoryShards.Commit commit;
        private boolean released;

        private Pin(long pinned, InMemoryShards.Commit commit)
        {
            this.pinned = pinned;
            this.commit = commit;
        }

        @Override
        public CommitData data()
        {
            return commit.data;
        }

        @Override
        public Collection<Path> files()
        {
            checkPinned();
            return List.of(InMemoryShards.file(directory, pinned));
        }

        @Override
        public ShardReader openReader()
        {
            checkPinned();
            return new InMemoryShardReader(commit.documents);
        }

        private synchronized void checkPinned()
        {
            if (released)
                throw new IllegalStateException("The commit is not pinned any more");
        }

        @Override
        public void verify(BooleanSupplier stopped) throws IOException
        {
            for (Path file : files())
            {
                if (stopped.getAsBoolean())
                    throw new OperationStoppedException();
                if (InMemoryShards.isDamaged(file, commit))
                    throw damaged(file);
            }
        }

        private IOException damaged(Path file)
        {
            String message = file + " is damaged";
            synchronized (InMemoryShardEngine.this)
            {
                if (pinned != generation)
                    return new IOException(message);
                EngineFailedException e = new EngineFailedException(message,
                                                                    EngineFailedException.Reason.CORRUPT, null);
                if (failure == null && !closed)
                    fail(e);
                return e;
            }
        }

        @Override
        public synchronized void close() throws IOException
        {
            if (released)
                return;
            released = true;
            unpin(pinned, commit);
        }
    }
}
