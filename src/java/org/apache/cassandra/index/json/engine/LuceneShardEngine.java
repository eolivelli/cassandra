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

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.index.IndexCommit;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.KeepOnlyLastCommitDeletionPolicy;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SegmentCommitInfo;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.index.SegmentReader;
import org.apache.lucene.index.SnapshotDeletionPolicy;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.similarities.BM25Similarity;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.store.ChecksumIndexInput;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.Lock;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.IOUtils;
import org.apache.lucene.util.InfoStream;

/**
 * A shard stored by Lucene. Its documents are sorted by token in each segment, and tombstones are the soft-deleted
 * documents of Lucene.
 */
final class LuceneShardEngine implements ShardEngine
{
    private static final Logger logger = LoggerFactory.getLogger(LuceneShardEngine.class);

    private static final String USER_DATA_PREFIX = "user:";
    private static final String VECTOR_INDEX_PREFIX = "vectors:";

    /** In the data of the only commit of a part until the split has given it its own. */
    private static final String UNFINISHED = "unfinished";

    private static final int VERIFY_STEP_BYTES = 1 << 16;

    /** How the message of the exception that Lucene throws when a shard is full begins. */
    private static final String FULL_SHARD = "number of documents in the index cannot exceed";

    /**
     * The heap that Lucene 9.8 keeps for a segment, and for each of its fields, on JDK 21: the growth of the used heap
     * with 50 opened readers, of segments with 20 and with 200 fields of the types KEYWORD, LONG, TERMS and DOUBLE.
     */
    private static final long READER_STATE_BYTES_PER_SEGMENT = 12_000;
    private static final long READER_STATE_BYTES_PER_FIELD = 1_400;

    private final LuceneShards shards;
    private final ShardDirectory directory;
    private final ShardMerges merges;
    private final SnapshotDeletionPolicy commits = new SnapshotDeletionPolicy(new KeepOnlyLastCommitDeletionPolicy());
    private final IndexWriter writer;
    private final ShardFields fields = new ShardFields();

    private final Object committing = new Object();
    private final Object refreshing = new Object();
    private final Object closing = new Object();

    private final AtomicLong lastChange = new AtomicLong();
    private volatile long committedChange;

    /** Documents may have been removed, and not replaced, since the last refresh. */
    private final AtomicBoolean removed = new AtomicBoolean();

    private volatile CommitData openedCommit;
    private volatile ShardRole role;
    private volatile View view;
    /** The merges that had ended when the last refresh started. Written under the lock of the refreshes. */
    private volatile long mergesAtRefresh;
    /** The view of the last refresh and the earlier ones that a reader still uses. */
    private final Set<View> openViews = ConcurrentHashMap.newKeySet();
    private final DocumentsWithoutSortKey withoutSortKey = new DocumentsWithoutSortKey();
    private volatile long bufferSetting;
    private volatile long lastBufferedBytes;
    private volatile boolean closed;
    private final AtomicReference<EngineFailedException> failure = new AtomicReference<>();

    private LuceneShardEngine(LuceneShards shards, ShardDirectory directory, IndexWriterConfig.OpenMode mode,
                              ShardRole role) throws IOException
    {
        this.shards = shards;
        this.directory = directory;
        this.role = role;
        this.merges = new ShardMerges(this, shards.merges, shards.settings, shards.listener);
        this.writer = new IndexWriter(directory, writerConfig(mode));
        try
        {
            merges.setWriter(writer);
            if (mode == IndexWriterConfig.OpenMode.APPEND)
            {
                IndexCommit commit = commits.snapshot();
                openedCommit = decode(commit.getUserData());
                commits.release(commit);
            }
            view = newView(DirectoryReader.open(writer), null);
            for (LeafReaderContext context : view.reader.leaves())
                fields.add(context.reader().getFieldInfos());
            merges.updateSegments();
        }
        catch (Throwable t)
        {
            IOUtils.closeWhileHandlingException(view == null ? null : view.reader, writer::rollback);
            throw t;
        }
    }

    /**
     * What Lucene takes from its process-wide defaults, which anybody can change, is set here.
     */
    private IndexWriterConfig writerConfig(IndexWriterConfig.OpenMode mode)
    {
        bufferSetting = shards.settings.maxBufferedBytes();
        return new IndexWriterConfig((Analyzer) null)
                   .setOpenMode(mode)
                   .setCodec(shards.codec(fields::isVersion))
                   .setSimilarity(new BM25Similarity())
                   .setInfoStream(InfoStream.NO_OUTPUT)
                   .setIndexSort(new Sort(new SortField(LuceneDocuments.TOKEN, SortField.Type.LONG)))
                   .setSoftDeletesField(LuceneDocuments.TOMBSTONE)
                   .setIndexDeletionPolicy(commits)
                   .setMergePolicy(merges.policy())
                   .setMergeScheduler(merges.scheduler())
                   .setMaxFullFlushMergeWaitMillis(0)
                   .setUseCompoundFile(false)
                   .setCommitOnClose(false)
                   .setRAMBufferSizeMB(writerBufferMegabytes(bufferSetting));
    }

    /**
     * The writer does not count what it is writing to a segment, and threads can fill as much again meanwhile.
     */
    private static double writerBufferMegabytes(long maxBufferedBytes)
    {
        return maxBufferedBytes / 2.0 / (1 << 20);
    }

    /**
     * @param directory it is closed with the engine, and when this fails
     */
    static LuceneShardEngine create(LuceneShards shards, ShardDirectory directory, CommitData data, ShardRole role)
    throws IOException
    {
        return open(shards, directory, IndexWriterConfig.OpenMode.CREATE, role, null,
                    engine -> engine.commitFirst(data));
    }

    static LuceneShardEngine open(LuceneShards shards, ShardDirectory directory, ShardRole role) throws IOException
    {
        // a shard left with many segments merges them without waiting for a write
        return open(shards, directory, IndexWriterConfig.OpenMode.APPEND, role, LuceneShardEngine::readLastCommit,
                    engine -> engine.merges.find());
    }

    /**
     * @throws CorruptIndexException also when the shard is a part whose split has not ended
     * @throws ShardCodec.UnsupportedFormatException when it has a codec or a format that this release does not have
     */
    static SegmentInfos readLastCommit(Directory directory) throws IOException
    {
        SegmentInfos last;
        try
        {
            last = SegmentInfos.readLatestCommit(directory);
        }
        catch (IllegalArgumentException e)
        {
            // the commit file is not damaged: the lookup of a codec or of a sort provider by its name failed
            throw new ShardCodec.UnsupportedFormatException("The last commit has a codec or a format that this " +
                                                            "release does not have", e);
        }
        if (last.getUserData().containsKey(UNFINISHED))
            throw new CorruptIndexException("The split that made this part has not ended", last.getSegmentsFileName());
        ShardCodec.checkFormats(directory, last);
        return last;
    }

    private interface Preparation
    {
        void prepare(LuceneShardEngine engine) throws IOException;
    }

    private interface CommitReading
    {
        SegmentInfos read(Directory directory) throws IOException;
    }

    /**
     * @param lastCommit reads the commit to open, null when there is none
     */
    private static LuceneShardEngine open(LuceneShards shards, ShardDirectory directory,
                                          IndexWriterConfig.OpenMode mode, ShardRole role,
                                          @Nullable CommitReading lastCommit, Preparation preparation)
    throws IOException
    {
        LuceneShardEngine engine = null;
        try
        {
            if (lastCommit != null)
                prepareLastCommit(directory, lastCommit);
            engine = new LuceneShardEngine(shards, directory, mode, role);
            preparation.prepare(engine);
            return engine;
        }
        catch (Throwable t)
        {
            IOUtils.closeWhileHandlingException(engine == null ? null : engine::close, directory);
            throw t;
        }
    }

    /**
     * Leaves the last commit alone in the directory, and durable.
     */
    private static void prepareLastCommit(ShardDirectory directory, CommitReading lastCommit) throws IOException
    {
        try (Lock ignored = directory.obtainLock(IndexWriter.WRITE_LOCK_NAME))
        {
            SegmentInfos last = lastCommit.read(directory);
            // the process may have ended between the renaming of the file of the commit and the sync
            directory.syncMetaData();
            directory.addSynced(last.files(true));
            // the writer would delete the commits that were pinned, but it reads them before, and one may be damaged
            for (String name : directory.listAll())
            {
                if (name.startsWith(IndexFileNames.SEGMENTS) && !name.equals(last.getSegmentsFileName()))
                    directory.deleteFile(name);
            }
        }
    }

    private void commitFirst(CommitData data) throws IOException
    {
        writeCommit(() -> data, () -> {});
        updateView();
        merges.updateSegments();
        openedCommit = data;
    }

    Path path()
    {
        return directory.path();
    }

    private static Map<String, String> encode(CommitData data)
    {
        Map<String, String> encoded = new HashMap<>();
        for (Map.Entry<String, String> entry : data.userData().entrySet())
            encoded.put(USER_DATA_PREFIX + entry.getKey(), entry.getValue());
        for (String index : data.maintainedVectorIndexes())
            encoded.put(VECTOR_INDEX_PREFIX + index, "");
        return encoded;
    }

    static CommitData decode(Map<String, String> encoded)
    {
        Map<String, String> userData = new HashMap<>();
        Set<String> vectorIndexes = new HashSet<>();
        for (Map.Entry<String, String> entry : encoded.entrySet())
        {
            String key = entry.getKey();
            if (key.startsWith(USER_DATA_PREFIX))
                userData.put(key.substring(USER_DATA_PREFIX.length()), entry.getValue());
            else if (key.startsWith(VECTOR_INDEX_PREFIX))
                vectorIndexes.add(key.substring(VECTOR_INDEX_PREFIX.length()));
        }
        return new CommitData(userData, vectorIndexes);
    }

    boolean isUsable()
    {
        return !closed && failure.get() == null;
    }

    void checkUsable() throws EngineFailedException
    {
        if (closed)
            throw closed(null);
        EngineFailedException e = failure.get();
        if (e != null)
            throw e;
    }

    private IllegalStateException closed(@Nullable Throwable cause)
    {
        return new IllegalStateException(path() + " is closed", cause);
    }

    /**
     * To be called with what ended a change, a refresh, a commit or a merge. The first failure stays.
     *
     * @return the exception for the caller
     * @throws IllegalStateException when the engine has been closed meanwhile
     */
    EngineFailedException failed(Throwable t)
    {
        if (closed)
            throw closed(t);
        return fail(t);
    }

    EngineFailedException fail(Throwable t)
    {
        Throwable tragedy = writer.getTragicException();
        Throwable cause = tragedy == null ? t : tragedy;
        recordFailure(asFailure(cause));
        EngineFailedException first = failure.get();
        return first == null ? asFailure(cause) : first;
    }

    /**
     * A merge has no caller that could tell of its failure, so it is logged here.
     */
    private void recordFailure(EngineFailedException e)
    {
        if (closed || !failure.compareAndSet(null, e))
            return;
        merges.stopAll();
        logger.error("The shard {} has failed", path(), e);
        if (e.getCause() instanceof Error)
            JVMStabilityInspector.inspectThrowable(e.getCause());
    }

    private EngineFailedException asFailure(Throwable cause)
    {
        return new EngineFailedException(path() + " has failed",
                                         LuceneShards.isDamage(cause) ? EngineFailedException.Reason.CORRUPT
                                                                      : EngineFailedException.Reason.FAILED,
                                         cause);
    }

    /**
     * @return the exception for the caller of a read, which is a failure of the engine when a file is damaged
     */
    private IOException readFailure(IOException e)
    {
        return LuceneShards.isDamage(e) ? damaged(e) : e;
    }

    /**
     * @return what tells of the damage, also when the engine had failed before for another reason
     */
    private EngineFailedException damaged(IOException e)
    {
        EngineFailedException damage = asFailure(e);
        recordFailure(damage);
        return damage;
    }

    /**
     * An interrupt closes the file that its thread reads or writes, and the writer does not survive it. So a thread
     * that is interrupted already is turned away before it reaches a file.
     */
    private static void checkNotInterrupted()
    {
        if (Thread.currentThread().isInterrupted())
            throw new OperationStoppedException();
    }

    /**
     * Runs what releases something, which cannot be refused: Lucene tests the lock of the directory before it deletes a
     * file, and the interrupt would close the file of the lock. The thread is interrupted again afterwards.
     */
    static void release(Closeable resource) throws IOException
    {
        boolean interrupted = Thread.interrupted();
        try
        {
            resource.close();
        }
        finally
        {
            if (interrupted)
                Thread.currentThread().interrupt();
        }
    }

    private long removed(long sequence)
    {
        removed.set(true);
        return changed(sequence);
    }

    private long changed(long sequence)
    {
        lastChange.accumulateAndGet(sequence, Math::max);
        return sequence;
    }

    @Override
    public AppliedBatch apply(List<DocumentUpdate> updates) throws IOException
    {
        checkUsable();
        checkNotInterrupted();
        updateBufferSetting();
        long sequence = lastChange.get();
        List<AppliedBatch.Rejection> rejections = new ArrayList<>();
        for (DocumentUpdate update : updates)
        {
            try
            {
                sequence = Math.max(sequence, changed(apply(update)));
            }
            catch (IllegalArgumentException e)
            {
                // Lucene throws the same exception when the shard is full
                if (writer.getTragicException() != null || String.valueOf(e.getMessage()).startsWith(FULL_SHARD))
                    throw failed(e);
                if (!(e instanceof ShardFields.RefusedException))
                    NoSpamLogger.log(logger, NoSpamLogger.Level.ERROR, 1, TimeUnit.MINUTES,
                                     "Lucene has rejected a document that the check of {} let through", path(), e);
                rejections.add(new AppliedBatch.Rejection(update, e));
            }
            catch (Throwable t)
            {
                throw failed(t);
            }
        }
        return new AppliedBatch(sequence, rejections);
    }

    private void updateBufferSetting()
    {
        long setting = shards.settings.maxBufferedBytes();
        if (setting == bufferSetting)
            return;
        writer.getConfig().setRAMBufferSizeMB(writerBufferMegabytes(setting));
        bufferSetting = setting;
    }

    private long apply(DocumentUpdate update) throws IOException
    {
        DocumentKey key = update.key();
        DocumentDescription document = update.document();
        if (document == null)
            return removed(key.isTermHashed() ? writer.deleteDocuments(new DocumentKeyQuery(key))
                                              : writer.deleteDocuments(term(key)));
        // the vectors that are kept have been checked with the document that brought them
        fields.check(document.key(), document.values());
        if (update.kind() == DocumentUpdate.Kind.REPLACE_KEEPING_VECTORS)
            document = withVectorsOfTheView(document);
        // the methods for several documents take a query too, unlike the one for a single document
        List<List<IndexableField>> documents = Collections.singletonList(LuceneDocuments.translate(document));
        if (update.kind() == DocumentUpdate.Kind.ADD)
            return writer.addDocuments(documents);
        return key.isTermHashed() ? writer.updateDocuments(new DocumentKeyQuery(key), documents)
                                  : writer.updateDocuments(term(key), documents);
    }

    private static Term term(DocumentKey key)
    {
        return new Term(LuceneDocuments.KEY, LuceneDocuments.ref(key.term()));
    }

    private DocumentDescription withVectorsOfTheView(DocumentDescription document) throws IOException
    {
        View current = acquireView();
        try (LuceneShardReader reader = new LuceneShardReader(current.reader, shards.settings, path(),
                                                              withoutSortKey, this::readFailure))
        {
            StoredDocument replaced = reader.lookup(document.key());
            if (replaced == null)
                return document;

            Set<String> kept = new HashSet<>();
            List<FieldValue> values = new ArrayList<>();
            for (String index : current.vectorIndexes())
            {
                FieldDescription id = FieldDescription.vectorId(index);
                FieldDescription hash = FieldDescription.vectorHash(index);
                if (!replaced.hasValue(id))
                    continue;
                kept.add(id.name());
                kept.add(hash.name());
                values.add(FieldValue.ofLong(id, replaced.longValue(id)));
                if (replaced.hasValue(hash))
                    values.add(FieldValue.ofLong(hash, replaced.longValue(hash)));
            }
            for (FieldValue value : document.values())
            {
                if (!kept.contains(value.field().name()))
                    values.add(value);
            }
            return document.isTombstone() ? DocumentDescription.tombstone(document.key(), values)
                                          : DocumentDescription.document(document.key(), values);
        }
    }

    @Override
    public long deleteTokens(TokenIntervals tokens) throws IOException
    {
        checkUsable();
        checkNotInterrupted();
        try
        {
            return removed(writer.deleteDocuments(LuceneQueries.tokens(tokens)));
        }
        catch (Throwable t)
        {
            throw failed(t);
        }
    }

    @Override
    public long deleteMatching(QueryDescription query) throws IOException
    {
        checkUsable();
        checkNotInterrupted();
        Query translated = LuceneQueries.translate(query);
        try
        {
            return removed(writer.deleteDocuments(translated));
        }
        catch (Throwable t)
        {
            throw failed(t);
        }
    }

    @Override
    public long deleteAll() throws IOException
    {
        checkUsable();
        checkNotInterrupted();
        try
        {
            merges.stopAll();
            long sequence = changed(writer.deleteAll());
            fields.clear();
            merges.updateSegments();
            return sequence;
        }
        catch (Throwable t)
        {
            throw failed(t);
        }
    }

    @Override
    public long addShards(Collection<Path> others) throws IOException
    {
        checkUsable();
        checkNotInterrupted();
        List<ShardDirectory> directories = new ArrayList<>(others.size());
        try
        {
            for (Path other : others)
            {
                if (!Files.isDirectory(other))
                    throw new IOException(other + " does not exist");
                directories.add(shards.openDirectory(other));
            }
            List<FieldInfos> added = new ArrayList<>();
            for (ShardDirectory other : directories)
            {
                SegmentInfos commit = readLastCommit(other);
                other.addSynced(commit.files(true));
                for (SegmentCommitInfo segment : commit)
                    added.add(ShardCodec.fieldInfos(other, segment));
            }
            // the writer knows them, in this order, also when it fails to add the shards
            for (FieldInfos segment : added)
                fields.add(segment);
            return changed(writer.addIndexes(directories.toArray(new Directory[0])));
        }
        catch (Throwable t)
        {
            if (closed || writer.getTragicException() != null)
                throw failed(t);
            throw t;
        }
        finally
        {
            IOUtils.closeWhileHandlingException(directories);
        }
    }

    @Override
    public List<ShardEngine> split(List<Part> parts) throws IOException
    {
        checkUsable();
        checkNotInterrupted();
        if (lastChange.get() > committedChange)
            throw new IllegalStateException(path() + " has changes that are not committed");
        List<ShardEngine> engines = new ArrayList<>(parts.size());
        try (Pin commit = pinLastCommit())
        {
            for (Part part : parts)
                engines.add(createPart(commit, part));
            return engines;
        }
        catch (Throwable t)
        {
            for (ShardEngine engine : engines)
                IOUtils.closeWhileHandlingException(engine::close);
            // this engine has not failed
            if (t instanceof EngineFailedException)
                throw new IOException("Cannot split " + path(), t);
            throw t;
        }
    }

    /**
     * Opens a copy of the commit, and replaces it by one without the other documents. Until then the copy is marked, so
     * that nobody takes it for a shard after a crash.
     */
    private ShardEngine createPart(Pin commit, Part part) throws IOException
    {
        ShardDirectory target = shards.createDirectory(part.directory());
        try
        {
            String commitFile = commit.commit.getSegmentsFileName();
            Set<String> files = new HashSet<>(commit.commit.getFileNames());
            files.remove(commitFile);
            for (String file : files)
                target.copyFrom(directory, file, file, IOContext.DEFAULT);
            // those that could not be linked: what is opened is taken for durable
            target.sync(files);
            SegmentInfos unfinished = SegmentInfos.readCommit(directory, commitFile);
            unfinished.setUserData(Collections.singletonMap(UNFINISHED, ""), true);
            unfinished.commit(target);
        }
        catch (Throwable t)
        {
            IOUtils.closeWhileHandlingException(target);
            throw t;
        }
        return open(shards, target, IndexWriterConfig.OpenMode.APPEND, role, SegmentInfos::readLatestCommit, engine -> {
            engine.deleteTokens(LuceneQueries.complement(part.tokens()));
            engine.commitFirst(part.data());
            engine.merges.markSegmentsOfSplit();
        });
    }

    @Override
    public boolean refresh() throws IOException
    {
        checkUsable();
        checkNotInterrupted();
        try
        {
            if (!updateView())
                return false;
            merges.find();
            return true;
        }
        catch (Throwable t)
        {
            throw failed(t);
        }
    }

    private boolean updateView() throws IOException
    {
        synchronized (refreshing)
        {
            checkUsable();
            // read before the reader is opened, which then shows the segments of these merges
            long ended = merges.ended();
            View before = view;
            // Lucene does not take the removal of a tombstone, which is deleted for it already, for a change
            DirectoryReader reader = removed.getAndSet(false) ? DirectoryReader.open(writer)
                                                              : DirectoryReader.openIfChanged(before.reader, writer);
            if (reader == null)
            {
                mergesAtRefresh = ended;
                return false;
            }
            View after = newView(reader, before);
            // a commit gives a new reader also when no document has changed
            boolean changed = !after.hasSegmentsOf(before);
            view = after;
            mergesAtRefresh = ended;
            before.reader.decRef();
            return changed;
        }
    }

    /**
     * @param reader it is closed when this fails
     */
    private View newView(DirectoryReader reader, @Nullable View previous)
    {
        try
        {
            View opened = new View(reader, previous);
            openViews.add(opened);
            reader.getReaderCacheHelper().addClosedListener(ignored -> openViews.remove(opened));
            return opened;
        }
        catch (Throwable t)
        {
            IOUtils.closeWhileHandlingException(reader);
            throw t;
        }
    }

    /**
     * @return the views that are open: the last one while the engine is open, and those that a reader still uses
     */
    @VisibleForTesting
    int openViews()
    {
        return openViews.size();
    }

    @Override
    public ShardReader acquireReader() throws IOException
    {
        return new LuceneShardReader(acquireView().reader, shards.settings, path(), withoutSortKey, this::readFailure);
    }

    /**
     * @return the view of the last refresh, with a reference to its reader for the caller to give back
     */
    private View acquireView() throws IOException
    {
        while (true)
        {
            checkUsable();
            View current = view;
            // it fails when a refresh or the end of the engine came in between
            if (current.reader.tryIncRef())
                return current;
        }
    }

    @Override
    public long commit(Supplier<CommitData> data, CommitStep beforeDurable) throws IOException
    {
        long sequence = writeCommit(data, beforeDurable);
        try
        {
            merges.find();
        }
        catch (Throwable t)
        {
            throw failed(t);
        }
        return sequence;
    }

    private long writeCommit(Supplier<CommitData> data, CommitStep beforeDurable) throws IOException
    {
        synchronized (committing)
        {
            checkUsable();
            checkNotInterrupted();
            Throwable[] refusal = new Throwable[1];
            // the writer keeps what it is given until the next commit
            AtomicReference<Supplier<CommitData>> asked = new AtomicReference<>(data);
            Iterable<Map.Entry<String, String>> encoded = () -> {
                try
                {
                    return encode(asked.get().get()).entrySet().iterator();
                }
                catch (RuntimeException | Error e)
                {
                    refusal[0] = e;
                    throw e;
                }
            };
            try
            {
                writer.setLiveCommitData(encoded);
                // the files of the commit are synced, and a restart does not find it until the next call
                writer.prepareCommit();
                beforeDurable.run();
                long sequence = writer.commit();
                committedChange = sequence;
                return sequence;
            }
            catch (Throwable t)
            {
                if (t == refusal[0] && writer.getTragicException() == null)
                    throw t;
                throw failed(t);
            }
            finally
            {
                asked.set(null);
            }
        }
    }

    @Override
    public CommitData openedCommit()
    {
        return openedCommit;
    }

    @Override
    public Pin pinLastCommit() throws IOException
    {
        checkUsable();
        return new Pin(commits.snapshot());
    }

    @Override
    public void maybeMerge() throws IOException
    {
        checkUsable();
        try
        {
            merges.find();
        }
        catch (Throwable t)
        {
            throw failed(t);
        }
    }

    @Override
    public boolean hasPendingMerges()
    {
        return isUsable() && merges.hasPending();
    }

    @Override
    public boolean mergedSinceRefresh()
    {
        return isUsable() && merges.ended() != mergesAtRefresh;
    }

    @Override
    public void expungeDeletes(BooleanSupplier stopped) throws IOException
    {
        checkUsable();
        checkNotInterrupted();
        try
        {
            merges.expunge(stopped);
        }
        catch (OperationStoppedException e)
        {
            throw e;
        }
        catch (Throwable t)
        {
            throw failed(t);
        }
    }

    @Override
    public ShardStatistics statistics()
    {
        try
        {
            lastBufferedBytes = writer.ramBytesUsed();
        }
        catch (AlreadyClosedException e)
        {
            // the last number stays
        }
        long[] segmentBytes = merges.segmentBytes();
        long diskBytes = 0;
        for (long bytes : segmentBytes)
            diskBytes += bytes;
        View current = view;
        return new ShardStatistics.Builder()
                   .liveDocuments(current.liveDocuments)
                   .tombstones(current.tombstones)
                   .removedDocuments(current.removedDocuments)
                   .heldDocuments(writer.getPendingNumDocs())
                   .documentLimit(IndexWriter.MAX_DOCS)
                   .segments(segmentBytes.length)
                   .diskBytes(diskBytes)
                   .backlogSegments(merges.backlogSegments())
                   .backlogBytes(merges.backlogBytes())
                   .readerStateBytes(current.readerStateBytes)
                   .liveDocsBytes(current.liveDocsBytes + merges.tombstonePositionsBytes())
                   .bufferedBytes(lastBufferedBytes)
                   .build();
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
    @Nullable
    public EngineFailedException failure()
    {
        return failure.get();
    }

    @Override
    public void close() throws IOException
    {
        synchronized (closing)
        {
            if (closed)
                return;
            closed = true;
            merges.stopAll();
            // a refresh that runs replaces the view
            Closeable releaseView = () -> {
                synchronized (refreshing)
                {
                    view.reader.decRef();
                }
            };
            release(() -> IOUtils.close(this::rollback, releaseView, directory));
        }
    }

    private void rollback() throws IOException
    {
        try
        {
            writer.rollback();
        }
        catch (AlreadyClosedException e)
        {
            // the lock of the directory was lost with what made the engine fail; the writer has released everything
            if (failure.get() == null)
                throw e;
        }
    }

    /**
     * The reader of a refresh, with what is counted once for it.
     */
    private static final class View
    {
        private final DirectoryReader reader;
        private final long liveDocuments;
        private final long tombstones;
        private final long removedDocuments;
        private final long readerStateBytes;
        private final long liveDocsBytes;
        /** The documents in each set of documents. A segment keeps its set until one of them is removed. */
        private final Map<Bits, Integer> counts = new IdentityHashMap<>();
        private volatile Set<String> vectorIndexes;

        /**
         * @param reader from the writer: its live documents are those without the tombstones
         */
        private View(DirectoryReader reader, @Nullable View previous)
        {
            long documents = 0;
            long stateBytes = 0;
            long bitsetBytes = 0;
            for (LeafReaderContext context : reader.leaves())
            {
                SegmentReader leaf = (SegmentReader) context.reader();
                Bits hard = leaf.getHardLiveDocs();
                documents += hard == null ? leaf.maxDoc() : count(hard, previous);
                stateBytes += READER_STATE_BYTES_PER_SEGMENT;
                stateBytes += READER_STATE_BYTES_PER_FIELD * leaf.getFieldInfos().size();
                bitsetBytes += bytes(hard);
                if (leaf.getLiveDocs() != hard)
                    bitsetBytes += bytes(leaf.getLiveDocs());
            }
            this.reader = reader;
            this.liveDocuments = reader.numDocs();
            this.tombstones = documents - liveDocuments;
            this.removedDocuments = reader.maxDoc() - documents;
            this.readerStateBytes = stateBytes;
            this.liveDocsBytes = bitsetBytes;
        }

        private int count(Bits documents, @Nullable View previous)
        {
            Integer count = previous == null ? null : previous.counts.get(documents);
            if (count == null)
                count = FixedBitSet.copyOf(documents).cardinality();
            counts.put(documents, count);
            return count;
        }

        /**
         * @return the vector indexes of which some document may have an id
         */
        private Set<String> vectorIndexes()
        {
            Set<String> indexes = vectorIndexes;
            if (indexes == null)
                vectorIndexes = indexes = LuceneShardReader.vectorIndexes(reader);
            return indexes;
        }

        private void addFileNames(Set<String> names) throws IOException
        {
            for (LeafReaderContext context : reader.leaves())
                names.addAll(((SegmentReader) context.reader()).getSegmentInfo().files());
        }

        private static long bytes(@Nullable Bits documents)
        {
            return documents == null ? 0 : FixedBitSet.bits2words(documents.length()) * (long) Long.BYTES;
        }

        /**
         * @return true when both have the same segments with the same documents
         */
        private boolean hasSegmentsOf(View other)
        {
            List<LeafReaderContext> leaves = reader.leaves();
            List<LeafReaderContext> others = other.reader.leaves();
            if (leaves.size() != others.size())
                return false;
            for (int i = 0; i < leaves.size(); i++)
            {
                SegmentReader leaf = (SegmentReader) leaves.get(i).reader();
                SegmentReader otherLeaf = (SegmentReader) others.get(i).reader();
                if (leaf.getCoreCacheHelper().getKey() != otherLeaf.getCoreCacheHelper().getKey()
                    || leaf.getLiveDocs() != otherLeaf.getLiveDocs()
                    || leaf.getHardLiveDocs() != otherLeaf.getHardLiveDocs())
                    return false;
            }
            return true;
        }
    }

    final class Pin implements PinnedCommit
    {
        private final IndexCommit commit;
        private boolean released;

        private Pin(IndexCommit commit)
        {
            this.commit = commit;
        }

        private synchronized void checkPinned()
        {
            if (released)
                throw new IllegalStateException("The commit is not pinned any more");
        }

        @Override
        public CommitData data()
        {
            try
            {
                return decode(commit.getUserData());
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }

        @Override
        public Collection<Path> files()
        {
            checkPinned();
            List<Path> files = new ArrayList<>();
            for (String name : fileNames(commit))
                files.add(path().resolve(name));
            return files;
        }

        /**
         * The directory of the engine may be closed, so this one has its own.
         */
        @Override
        public ShardReader openReader() throws IOException
        {
            checkPinned();
            try (Directory own = shards.openLuceneDirectory(path()))
            {
                return new LuceneShardReader(DirectoryReader.open(new CommitIn(own, commit)), shards.settings,
                                             path(), withoutSortKey, this::readFailure);
            }
            catch (IOException e)
            {
                throw readFailure(e);
            }
        }

        /**
         * @return the exception for the caller of a read, which is a failure of the engine unless the damaged file is
         * known to be one that only pinned commits have
         */
        private IOException readFailure(IOException e)
        {
            if (!LuceneShards.isDamage(e))
                return e;
            try
            {
                // a file in use counts more: Lucene names the file of the commit too when another one is missing
                return !isAnyNamedBy(usedFileNames(), e) && isAnyNamedBy(commit.getFileNames(), e) ? e : damaged(e);
            }
            catch (IOException e2)
            {
                e.addSuppressed(e2);
                return damaged(e);
            }
        }

        @Override
        public void verify(BooleanSupplier stopped) throws IOException
        {
            checkPinned();
            try (Directory own = shards.openToVerify(path()))
            {
                for (String name : fileNames(commit))
                    verify(own, name, stopped);
            }
        }

        private void verify(Directory own, String name, BooleanSupplier stopped) throws IOException
        {
            try (ChecksumIndexInput input = own.openChecksumInput(name, IOContext.READONCE))
            {
                byte[] step = new byte[VERIFY_STEP_BYTES];
                long left = input.length() - CodecUtil.footerLength();
                while (left > 0)
                {
                    checkStopped(stopped);
                    int length = (int) Math.min(left, step.length);
                    input.readBytes(step, 0, length);
                    left -= length;
                }
                checkStopped(stopped);
                CodecUtil.checkFooter(input);
            }
            catch (IOException e)
            {
                Path file = path().resolve(name);
                if (!LuceneShards.isDamage(e))
                    throw new IOException(file + " cannot be read", e);
                IOException damage = new IOException(file + " is damaged", e);
                throw usedFileNames().contains(name) ? damaged(damage) : damage;
            }
        }

        private void checkStopped(BooleanSupplier stopped)
        {
            if (stopped.getAsBoolean())
                throw new OperationStoppedException();
        }

        @Override
        public synchronized void close() throws IOException
        {
            if (released)
                return;
            released = true;
            commits.release(commit);
            try
            {
                release(writer::deleteUnusedFiles);
            }
            catch (AlreadyClosedException e)
            {
                // the files are deleted when the shard is opened again
            }
        }
    }

    /**
     * A commit in another directory object than that of the writer.
     */
    private static final class CommitIn extends IndexCommit
    {
        private final Directory directory;
        private final IndexCommit commit;

        private CommitIn(Directory directory, IndexCommit commit)
        {
            this.directory = directory;
            this.commit = commit;
        }

        @Override
        public Directory getDirectory()
        {
            return directory;
        }

        @Override
        public String getSegmentsFileName()
        {
            return commit.getSegmentsFileName();
        }

        @Override
        public Collection<String> getFileNames() throws IOException
        {
            return commit.getFileNames();
        }

        @Override
        public int getSegmentCount()
        {
            return commit.getSegmentCount();
        }

        @Override
        public long getGeneration()
        {
            return commit.getGeneration();
        }

        @Override
        public Map<String, String> getUserData() throws IOException
        {
            return commit.getUserData();
        }

        @Override
        public void delete()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean isDeleted()
        {
            return commit.isDeleted();
        }
    }

    /**
     * Lucene tells which file is damaged in the messages of its exceptions only.
     */
    private static boolean isAnyNamedBy(Collection<String> files, Throwable t)
    {
        for (String file : files)
        {
            Pattern name = Pattern.compile("[/\\\\]" + Pattern.quote(file) + "(?![\\w.])");
            for (Throwable cause = t; cause != null; cause = cause.getCause())
            {
                if (cause.getMessage() != null && name.matcher(cause.getMessage()).find())
                    return true;
            }
        }
        return false;
    }

    /**
     * @return the files of the last commit and of the views that are open
     */
    private Set<String> usedFileNames() throws IOException
    {
        Set<String> names = new HashSet<>();
        for (View open : openViews)
            open.addFileNames(names);
        IndexCommit last = commits.snapshot();
        try
        {
            names.addAll(last.getFileNames());
            return names;
        }
        finally
        {
            commits.release(last);
        }
    }

    private static Collection<String> fileNames(IndexCommit commit)
    {
        try
        {
            return commit.getFileNames();
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }
}
