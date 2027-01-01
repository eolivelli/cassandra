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
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.LongConsumer;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.agrona.collections.IntArrayList;
import org.agrona.collections.LongArrayList;
import org.agrona.collections.LongHashSet;

import io.github.jbellis.jvector.vector.types.VectorFloat;

import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.OperationStoppedException;
import org.apache.cassandra.index.json.vector.LiveChange.DeletedRange;
import org.apache.cassandra.index.json.vector.VectorView.Parts;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.NoSpamLogger;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * The vectors of one vector index in one data directory, and which of them are live.
 * <p>
 * A vector goes into the log of the recent graph that takes writes, and into the queue of this graph, from which the
 * threads of {@link VectorBuilds} insert it. A graph that is large enough is frozen: a new log and a new graph take its
 * place, and it becomes a segment.
 * <p>
 * What a search sees is a {@link VectorView}. Only a {@link Publisher} replaces it, together with the readers of the
 * documents: what is live is what the documents name, and this object never decides it.
 * <p>
 * <b>Locks</b>, in the order in which a thread takes them: {@link #changing} for a change of the set of files, which
 * waits for the disk; {@link #appending} for the log; that of the publisher; that of a graph, a leaf. A refresh takes the
 * last two only.
 */
public final class VectorStore implements Closeable
{
    private static final Logger logger = LoggerFactory.getLogger(VectorStore.class);

    /** How many ids a store sets aside at most: 16 MB. */
    private static final int MAX_IDS_SET_ASIDE = 1 << 20;
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);
    private static final long MAX_LOOK_NANOS = TimeUnit.SECONDS.toNanos(2);

    /** What bounds the recent graphs of a store. */
    public static final class Limits
    {
        public static final int DEFAULT_INSERT_QUEUE = 5000;
        public static final int DEFAULT_FREEZE_VECTORS = 500_000;
        public static final long DEFAULT_STALL_NANOS = TimeUnit.SECONDS.toNanos(120);

        final int insertQueue;
        final long freezeBytes;
        final int freezeVectors;
        final long stallNanos;

        public Limits(int insertQueue, long freezeBytes, int freezeVectors)
        {
            this(insertQueue, freezeBytes, freezeVectors, DEFAULT_STALL_NANOS);
        }

        /**
         * @param insertQueue how many vectors wait for their insertion when the store counts as full: every search scores
         * each of them
         * @param freezeBytes the heap of a graph from which it is frozen; {@link VectorBuilds} also freezes the largest one
         * when all those of the node take half of their space
         * @param freezeVectors the vectors of a log from which its graph is frozen
         * @param stallNanos the time without progress, while vectors are queued, after which the store has failed
         */
        public Limits(int insertQueue, long freezeBytes, int freezeVectors, long stallNanos)
        {
            this.insertQueue = insertQueue;
            this.freezeBytes = freezeBytes;
            this.freezeVectors = freezeVectors;
            this.stallNanos = stallNanos;
        }
    }

    /** Makes the next view of a store from the last one. */
    public interface Update
    {
        /** Finds what {@link #apply} needs, which can take long. Not under the lock of the publisher. */
        default void prepare() throws IOException
        {
        }

        /** @return whether what {@link #prepare} found is of the last view; if not, {@link #apply} finds it again */
        default boolean isPrepared()
        {
            return true;
        }

        /** @return a new view, whose reference the caller takes over */
        VectorView apply(VectorView last) throws IOException;
    }

    /** Publishes the views of the stores of a data directory with the readers of its shards, one change at a time. */
    public interface Publisher
    {
        void publish(VectorStore store, Update update) throws IOException;
    }

    /** Who writes to the store: a shard. */
    public interface Writer
    {
        /** Gives the ids that documents name, or will, and that no view shows yet. */
        void forEachWaiting(LongConsumer ids);

        /** The store has room again after {@link #isFull}. */
        void mayGoOn();
    }

    /**
     * Says which vectors without a live bit a freeze has to keep. Asked when the freeze starts.
     * <p>
     * It speaks for the last commits only. The store itself keeps the vectors that no view shows yet: those that wait in
     * a {@link Writer}, and every vector while the bits do not say what the documents name. That is so from the opening
     * of a store with vectors, and from a refresh of a shard outside the view ({@link #refreshNotShown}), until a
     * liveness pass over the whole store ends.
     */
    public interface HeldVectors
    {
        /** Everything is kept: the last commit of a shard can still name any id. */
        HeldVectors ALL = (id, token) -> true;

        /** @return whether a restart can find a document that names the id */
        boolean isHeld(long id, long token);
    }

    /** The places where a test can run something in the middle of a change, on the thread that makes it. */
    enum Point
    {
        /** A vector is in the store, and its document is not applied. */
        ADDED,
        /** The vectors of a change are found, and it is not published. */
        PREPARED,
        /** A log is there, and no graph has it. Holds {@link #changing}. */
        LOG_ADDED,
        /** A freeze has read the ids that wait, and not the bits. */
        WAITING_READ,
        /** A freeze has written its segment, and no manifest has it. */
        SEGMENT_WRITTEN,
        /** A freeze has written the vectors that are live again to another log. Holds {@link #changing}. */
        LIVE_AGAIN_WRITTEN,
        /** The files have changed, and no view shows it. Holds {@link #changing}. */
        FILES_CHANGED,
        /** A liveness pass has read the documents, and its result is not published. Holds {@link #changing}. */
        PASS_READ
    }

    interface Hook
    {
        void at(Point point) throws IOException;
    }

    /** The change of the view that follows a change of the files. */
    private static final class FilesChange
    {
        final Update update;
        /** The graph that it brings, with the reference of its maker; {@code null} when there is none. */
        @Nullable
        final RecentGraph added;
        final boolean isFreeze;

        FilesChange(Update update, @Nullable RecentGraph added, boolean isFreeze)
        {
            this.update = update;
            this.added = added;
            this.isFreeze = isFreeze;
        }
    }

    /** What the refreshes change while a liveness pass runs: it does not change that. Used by the publisher. */
    private static final class ChangedMeanwhile
    {
        /** By part. */
        final BitSet[] positions;
        /** Those in no part. */
        final LongHashSet ids = new LongHashSet();
        final List<DeletedRange> deleted = new ArrayList<>();

        ChangedMeanwhile(int parts)
        {
            positions = new BitSet[parts];
            for (int part = 0; part < parts; part++)
                positions[part] = new BitSet();
        }
    }

    private final VectorStoreFiles files;
    private final VectorStoreFiles.Options options;
    private final VectorIds ids;
    private final Limits limits;
    private final HeldVectors held;
    private final VectorBuilds builds;
    private final List<Writer> writers = new CopyOnWriteArrayList<>();
    private final IdsSetAside setAside;

    private final Object changing = new Object();
    private final Object appending = new Object();
    /** Gets the new vectors. Written under {@link #appending}. */
    private volatile RecentGraph active;
    /** A log without a graph, which a freeze that failed has left. Guarded by {@link #changing}. */
    @Nullable
    private VectorLog unusedLog;
    /** The files have changed, and no view shows it, as its publication failed. Written under {@link #changing}. */
    @Nullable
    private volatile FilesChange unpublished;
    /**
     * Gets the vectors that a freeze left out and that are live again, when they are too many for the graph that takes
     * writes. No view has it yet. Written under {@link #changing}.
     */
    @Nullable
    private volatile RecentGraph liveAgain;
    private volatile Publisher publisher = new Publisher()
    {
        @Override
        public synchronized void publish(VectorStore store, Update update) throws IOException
        {
            update.prepare();
            replace(next(update));
        }
    };
    /** Written by the publisher, one thread at a time. */
    private volatile VectorView current;
    private volatile boolean isClosed;
    /** While a liveness pass runs. Written by the publisher. */
    @Nullable
    private volatile ChangedMeanwhile changedMeanwhile;
    /**
     * Why the bits do not say what the documents name: a {@link Writer} with a refresh that no view showed, or this store
     * from its opening, each with a number that is new each time. Guarded by itself.
     */
    private final Map<Object, Long> withoutBits = new IdentityHashMap<>();
    private long withoutBitsCount;
    @Nullable
    private volatile Throwable failure;
    private volatile boolean isLogFailed;
    private final LongAdder freezes = new LongAdder();
    private final LongAdder freezeNanos = new LongAdder();
    private final LongAdder lostVectors = new LongAdder();
    @VisibleForTesting
    volatile Hook hook = point -> {};

    private final Object counting = new Object();
    /** Of every recent graph. Guarded by {@link #counting}, as the writes of the next. */
    private int queued;
    private volatile boolean isFull;
    /** Counts what was done for this store, and the vectors that came to an empty queue. Guarded by {@link #counting}. */
    private long progress;
    /** The time without progress, as far as {@link #failIfStalled} was called. Guarded by {@link #counting}. */
    private long idleNanos;
    private long idleSinceProgress;
    private long lastLookNanos = nanoTime();
    /** {@link VectorBuilds.Look#done} at the last look. Guarded by {@link #counting}. */
    private long lastDone;

    private VectorStore(VectorStoreFiles files, VectorStoreFiles.Options options, VectorIds ids, Limits limits,
                        HeldVectors held, VectorBuilds builds, int maxIdsSetAside)
    {
        this.files = files;
        this.options = options;
        this.ids = ids;
        this.limits = limits;
        this.held = held;
        this.builds = builds;
        this.setAside = new IdsSetAside(maxIdsSetAside);
    }

    /**
     * Opens the store of the directory, or creates an empty one. The vectors of the logs are queued again; no vector is
     * live until a {@link #liveness pass} says so.
     *
     * @param stores the directory of the stores of every index
     * @param ids of the index: no other store of it has an id that is not allocated yet
     * @throws IOException also when a file of the store is damaged or cannot be read
     */
    public static VectorStore open(Path stores, VectorStoreFiles.Options options, VectorIds ids, Limits limits,
                                   HeldVectors held, VectorBuilds builds, long bootCounter) throws IOException
    {
        return open(stores, options, ids, limits, held, builds, bootCounter, MAX_IDS_SET_ASIDE);
    }

    static VectorStore open(Path stores, VectorStoreFiles.Options options, VectorIds ids, Limits limits, HeldVectors held,
                            VectorBuilds builds, long bootCounter, int maxIdsSetAside) throws IOException
    {
        VectorStoreFiles files = VectorStoreFiles.open(stores, options, bootCounter);
        if (files == null)
            files = VectorStoreFiles.create(stores, options, bootCounter);
        VectorStore store = new VectorStore(files, options, ids, limits, held, builds, maxIdsSetAside);
        try
        {
            store.load();
            builds.add(store);
            return store;
        }
        catch (IOException | RuntimeException | Error e)
        {
            files.close();
            throw e;
        }
    }

    private void load() throws IOException
    {
        List<RecentGraph> recents = new ArrayList<>();
        try
        {
            FileSet opened = files.acquire();
            boolean hasRecentLog = false;
            boolean hasBulkLog = false;
            try
            {
                for (VectorSegment segment : opened.segments())
                {
                    checkReady(segment);
                    SegmentIds column = segment.ids();
                    checkAllocated(column.get(column.size() - 1));
                }
                for (VectorLog log : opened.logs())
                {
                    checkReady(log);
                    if (log.kind() != VectorLog.Kind.RECENT)
                    {
                        hasBulkLog = true;
                        log.replay((record, position) -> checkAllocated(record.id));
                        continue;
                    }
                    hasRecentLog = true;
                    recents.add(newGraph(log));
                    replay(log, new Parts(opened.segments(), recents));
                }
            }
            finally
            {
                opened.release();
            }
            if (!hasRecentLog)
                recents.add(newGraph(addLog()));
            active = recents.get(recents.size() - 1);
            for (RecentGraph graph : recents)
            {
                if (graph != active)
                    graph.freeze();
            }
            if (!opened.segments().isEmpty() || recents.size() > 1 || active.size() > 0 || hasBulkLog)
                hasNoBits(this);
            FileSet set = files.acquire();
            Parts parts = new Parts(set.segments(), recents);
            LiveBits[] live = new LiveBits[parts.count()];
            Arrays.fill(live, LiveBits.NONE);
            current = new VectorView(set, parts, live);
        }
        finally
        {
            // the view has its own references
            for (RecentGraph graph : recents)
                graph.release();
        }
    }

    private static void checkReady(SharedFiles file) throws IOException
    {
        if (file.state() != FileState.READY)
            throw new IOException("The files " + file.paths() + " of a vector store are " + file.state(), file.failure());
    }

    private void checkAllocated(long id) throws IOException
    {
        if (Long.compareUnsigned(id, ids.highest()) > 0)
            throw new IOException("The vector store " + files.directory() + " has the vector id " + id
                                  + ", which would be allocated again: the highest one is " + ids.highest());
    }

    private void replay(VectorLog log, Parts parts) throws IOException
    {
        RecentGraph graph = parts.recents.get(parts.recents.size() - 1);
        VectorLog.Scan scan = log.replay((record, position) -> {
            checkAllocated(record.id);
            // a freeze that did not end wrote it into the next log too
            if (parts.find(record.id) >= 0)
                return;
            if (graph.add(record.id, record.token, record.key, record.stored != null, record.isUnitLength, position))
                countQueued(1);
        });
        if (scan.damagedRecords > 0 || scan.damagedBytes > 0)
            logger.warn("{} has {} damaged records, in {} bytes: their vectors are lost", log.path(), scan.damagedRecords,
                        scan.damagedBytes);
    }

    private RecentGraph newGraph(VectorLog log)
    {
        return new RecentGraph(log, options.dimension, options.similarity, builds.space(), builds.pool());
    }

    /** @return a graph of {@link #unusedLog}, which the caller sets to {@code null}. Guarded by {@link #changing} */
    private RecentGraph newGraph() throws IOException
    {
        if (unusedLog == null)
            unusedLog = addLog();
        hook.at(Point.LOG_ADDED);
        return newGraph(unusedLog);
    }

    /** Guarded by {@link #changing}, or while the store is opened. */
    private VectorLog addLog() throws IOException
    {
        VectorLog log = files.newLog(VectorLog.Kind.RECENT);
        commit(files.change().add(log), log);
        return log;
    }

    private static void commit(VectorStoreFiles.Change change, @Nullable SharedFiles added) throws IOException
    {
        try
        {
            change.commit();
        }
        catch (IOException | RuntimeException | Error e)
        {
            if (added != null)
                added.release();
            throw e;
        }
    }

    /** To be called before the first shard writes: from then on the publisher alone replaces the view. */
    public void publishBy(Publisher publisher)
    {
        this.publisher = publisher;
    }

    public void addWriter(Writer writer)
    {
        writers.add(writer);
    }

    /** To be called once no id of the writer waits any more. */
    public void removeWriter(Writer writer)
    {
        writers.remove(writer);
        synchronized (withoutBits)
        {
            withoutBits.remove(writer);
        }
    }

    /**
     * A refresh of the shard changed bits that no view got, as the shard serves in none. To be called before the writer
     * forgets the ids. Until a {@link #liveness pass} that starts after this ends, no freeze leaves anything out.
     */
    public void refreshNotShown(Writer writer)
    {
        hasNoBits(writer);
    }

    private void hasNoBits(Object reason)
    {
        synchronized (withoutBits)
        {
            withoutBits.put(reason, ++withoutBitsCount);
        }
    }

    public VectorIds ids()
    {
        return ids;
    }

    /**
     * Writes a vector into the log and queues it. Before this call the {@link Writer} gives its id, so that no freeze
     * takes it for a vector without a document. It is durable after the next {@link #sync}. Nothing happens when the store
     * {@linkplain #hasFailed has failed}, as it does when the log cannot be written, nor when the vector is there already.
     */
    public void add(long id, long token, Bytes key, VectorFloat<?> vector) throws IOException
    {
        try
        {
            synchronized (appending)
            {
                checkOpen();
                if (hasFailed())
                    return;
                if (active.find(id) >= 0)
                    return;
                queue(active, id, token, key, false, StoredVectors.isUnitLength(vector),
                      active.log().append(id, token, key, vector));
            }
        }
        catch (IOException e)
        {
            isLogFailed = true;
            fail(e);
            return;
        }
        builds.signal();
        hook.at(Point.ADDED);
    }

    /** By one thread at a time for each graph: {@link #appending} guards the one that takes writes. */
    private void queue(RecentGraph graph, long id, long token, Bytes key, boolean isStored, boolean isUnitLength,
                       long record)
    {
        graph.add(id, token, key, isStored, isUnitLength, record);
        countQueued(1);
    }

    private void checkOpen()
    {
        if (isClosed)
            throw new IllegalStateException("The vector store " + files.directory() + " is closed");
    }

    private void countQueued(int change)
    {
        boolean mayGoOn = false;
        synchronized (counting)
        {
            if (queued == 0 || change < 0)
                progress++;
            queued += change;
            if (queued >= limits.insertQueue)
            {
                isFull = !hasFailed();
            }
            else if (isFull && queued <= limits.insertQueue / 2)
            {
                isFull = false;
                mayGoOn = true;
            }
        }
        if (mayGoOn)
            letWritersGoOn();
    }

    private void letWritersGoOn()
    {
        for (Writer writer : writers)
            writer.mayGoOn();
    }

    /**
     * The store takes no vector any more, and its shards go on without it: the documents written from now on name vectors
     * that it does not have. A thread of the builds gives its recent graphs up, for the other stores to have their space.
     * Until another store takes its place, the index cannot answer for the directory.
     * <p>
     * No file says that a store has failed. It opens as a healthy one after a restart: the liveness pass of the opening
     * has to find the documents that name a vector which is not here, and to put it back.
     */
    void fail(Throwable cause)
    {
        synchronized (counting)
        {
            if (hasFailed())
                return;
            failure = cause;
            isFull = false;
        }
        logger.error("The vector store {} takes no vector any more", files.directory(), cause);
        letWritersGoOn();
        builds.signal();
    }

    public boolean hasFailed()
    {
        return failure != null;
    }

    /**
     * Fails the store when it has made no progress for the time of its limits, although vectors are queued or its freeze
     * fails while the space is full. Only the time counts in which the builds do nothing for any store, and in which this
     * one does not wait for space that others have: the last views, or the graphs of another store. To be called often: a
     * pause of the process between two calls counts for {@link #MAX_LOOK_NANOS} only. Never waits.
     */
    public void failIfStalled(long now)
    {
        // before the lock: the builds look at their stores under theirs
        VectorBuilds.Look builds = this.builds.lookAt(this);
        boolean waitsForSpace;
        IOException cause;
        synchronized (counting)
        {
            long counted = Math.max(0, Math.min(now - lastLookNanos, MAX_LOOK_NANOS));
            lastLookNanos = now;
            boolean isWorkDone = builds.isWorking || builds.done != lastDone;
            lastDone = builds.done;
            if (hasFailed() || isClosed)
                return;
            if (queued == 0 && !(builds.isFailing && builds.isSpaceFull) || idleSinceProgress != progress)
            {
                idleSinceProgress = progress;
                idleNanos = 0;
                return;
            }
            if (isWorkDone)
                return;
            waitsForSpace = builds.isSpaceFull;
            if (!waitsForSpace || builds.isFailing)
                idleNanos += counted;
            cause = idleNanos < limits.stallNanos
                    ? null
                    : new IOException("Nothing was done for " + TimeUnit.NANOSECONDS.toSeconds(limits.stallNanos)
                                      + " seconds, and " + queued + " vectors wait");
        }
        if (waitsForSpace)
            this.builds.releaseKeptViews();
        if (cause != null)
            fail(cause);
    }

    /** @return whether the builds have done something in this time, for any store: then a full one waits for its turn */
    public boolean isWorkDone(long now, long nanos)
    {
        return builds.isWorkDone(now, nanos);
    }

    /**
     * @return whether the shards have to wait before they add more: from the moment that the queue has its limit until it
     * is half empty
     */
    public boolean isFull()
    {
        return isFull;
    }

    /** @return the vectors that are not in a graph yet */
    public int queued()
    {
        synchronized (counting)
        {
            return queued;
        }
    }

    /** @return the heap of the last version of the live set */
    public long liveBytes()
    {
        return current.liveBytes();
    }

    /** @return the vectors of the last view, live or not */
    public long storedVectors()
    {
        return current.storedVectors();
    }

    /** @return the live vectors of the last view */
    public long liveVectors()
    {
        return current.liveVectors();
    }

    /** @return the heap of the recent graphs of the last view */
    public long recentBytes()
    {
        long bytes = 0;
        for (RecentGraph graph : current.parts.recents)
            bytes += graph.bytes();
        return bytes;
    }

    /** @return what the store has outside the heap: the stored vectors of recent graphs, and the records that searches keep */
    public long nativeBytes()
    {
        return files.nativeBytes();
    }

    /** @return the graphs that became a segment, or nothing when all their vectors were dead, since the store is open */
    public long freezes()
    {
        return freezes.sum();
    }

    /** @return the time that threads spent in the last steps of the freezes, those that failed included */
    public long freezeNanos()
    {
        return freezeNanos.sum();
    }

    /**
     * @return the vectors that were lost since the store is open, as their record in a log was damaged before they came to
     * a graph. The store does not have their ids any more, and takes them again
     */
    public long lostVectors()
    {
        return lostVectors.sum();
    }

    /**
     * @param id that the last document applied of a key names
     * @return whether the store has the vector, and nothing deleted it: then the key can keep it
     */
    public boolean isNamedVectorHere(long id)
    {
        VectorView view = acquire();
        try
        {
            return view.parts.find(id) >= 0 || (view.hasBulkLogs() && !setAside.contains(id));
        }
        finally
        {
            view.release();
        }
    }

    /**
     * Makes every vector added before the call durable. A shard calls it after its documents that name them are fixed for
     * a commit, and before this commit is durable. A log that cannot be synced fails the store, and not the commit. A store
     * that failed for another reason still syncs its logs: a restart replays them.
     */
    public void sync() throws IOException
    {
        VectorView view = acquire();
        try
        {
            if (isLogFailed)
                return;
            for (VectorLog log : view.files.logs())
                log.sync();
        }
        catch (IOException e)
        {
            isLogFailed = true;
            fail(e);
        }
        finally
        {
            view.release();
        }
    }

    /** @return the last view, which the caller releases */
    public VectorView acquire()
    {
        checkOpen();
        return acquireOpen();
    }

    /** As {@link #acquire}, by a thread of the builds: the store waits for it before it gives its last view back. */
    private VectorView acquireOpen()
    {
        while (true)
        {
            VectorView view = current;
            if (view.tryAcquire())
                return view;
            checkNotStopped();
        }
    }

    /**
     * For the publisher.
     *
     * @return the next view, not published yet, with a reference for {@link #replace}
     */
    public VectorView next(Update update) throws IOException
    {
        checkNotStopped();
        return update.apply(current);
    }

    /** For the publisher: the view is published. Takes the reference of {@link #next} over. */
    public void replace(VectorView next)
    {
        VectorView last = current;
        current = next;
        last.release();
    }

    /**
     * Finds the vectors of a change, outside the lock of the publisher.
     *
     * @return the update that applies it, also to a view whose parts are others by then
     */
    public Update resolve(LiveChange change) throws IOException
    {
        Update resolved = new Resolved(change, null);
        resolved.prepare();
        return resolved;
    }

    private final class Resolved implements Update
    {
        private final LiveChange change;
        /** Of a liveness pass, {@code null} for a refresh. */
        @Nullable
        private final ChangedMeanwhile meanwhile;
        @Nullable
        private volatile Places places;

        private Resolved(LiveChange change, @Nullable ChangedMeanwhile meanwhile)
        {
            this.change = change;
            this.meanwhile = meanwhile;
        }

        @Override
        public void prepare() throws IOException
        {
            VectorView view = acquire();
            try
            {
                if (places == null || places.parts != view.parts)
                    places = new Places(change, view);
            }
            finally
            {
                view.release();
            }
            hook.at(Point.PREPARED);
        }

        @Override
        public boolean isPrepared()
        {
            return places.parts == current.parts;
        }

        @Override
        public VectorView apply(VectorView last)
        {
            Places found = places.parts == last.parts ? places : new Places(change, last);
            return meanwhile == null ? changed(change, found, last) : afterPass(change, found, last, meanwhile);
        }
    }

    /** Where the vectors of a change are. */
    private static final class Places
    {
        final Parts parts;
        /** By part: the live vectors of the deleted ranges. */
        final LiveBits[] deleted;
        /** Places, -1 for an id that is not here. */
        final long[] cleared;
        final long[] set;

        Places(LiveChange change, VectorView view)
        {
            this.parts = view.parts;
            this.deleted = new LiveBits[parts.count()];
            for (int part = 0; part < deleted.length && !change.deleted.isEmpty(); part++)
                deleted[part] = deleted(change.deleted, view, part);
            this.cleared = find(change.cleared);
            this.set = find(change.set);
        }

        private long[] find(LongArrayList ids)
        {
            long[] places = new long[ids.size()];
            for (int i = 0; i < places.length; i++)
                places[i] = parts.find(ids.getLong(i));
            return places;
        }

        private static LiveBits deleted(List<DeletedRange> ranges, VectorView view, int part)
        {
            LiveBits.Change deleted = LiveBits.NONE.change();
            int segments = view.parts.segments.size();
            view.live(part).forEach(position -> {
                long id;
                long token;
                if (part < segments)
                {
                    VectorSegment segment = view.parts.segments.get(part);
                    id = segment.ids().get(position);
                    token = segment.tokens().get(position);
                }
                else
                {
                    RecentGraph graph = view.parts.recents.get(part - segments);
                    id = graph.id(position);
                    token = graph.token(position);
                }
                for (DeletedRange range : ranges)
                {
                    if (range.covers(id, token))
                        deleted.set(position);
                }
            });
            return deleted.done();
        }
    }

    /** What it does to {@link #setAside} and for a pass stays when the swap fails: the change is then made once more. */
    private VectorView changed(LiveChange change, Places places, VectorView last)
    {
        boolean hasBulkLogs = last.hasBulkLogs();
        ChangedMeanwhile meanwhile = changedMeanwhile;
        LiveBits.Change[] bits = bitsOf(last);
        for (int part = 0; part < bits.length; part++)
        {
            LiveBits deleted = places.deleted[part];
            if (deleted == null)
                continue;
            deleted.forEach(bits[part]::clear);
            if (meanwhile != null)
                deleted.forEach(meanwhile.positions[part]::set);
        }
        if (hasBulkLogs)
        {
            for (DeletedRange range : change.deleted)
                setAside.add(range);
        }
        if (meanwhile != null)
            meanwhile.deleted.addAll(change.deleted);
        for (int i = 0; i < places.cleared.length; i++)
        {
            long place = places.cleared[i];
            if (place >= 0)
                bits[Parts.part(place)].clear(Parts.position(place));
            else if (hasBulkLogs)
                setAside.add(change.cleared.getLong(i));
            note(meanwhile, place, change.cleared.getLong(i), hasBulkLogs);
        }
        for (int i = 0; i < places.set.length; i++)
        {
            long place = places.set[i];
            if (place >= 0)
                bits[Parts.part(place)].set(Parts.position(place));
            else if (hasBulkLogs)
                setAside.remove(change.set.getLong(i));
            note(meanwhile, place, change.set.getLong(i), hasBulkLogs);
        }
        return withBits(last, last.parts, bits);
    }

    private static void note(@Nullable ChangedMeanwhile meanwhile, long place, long id, boolean hasBulkLogs)
    {
        if (meanwhile == null)
            return;
        if (place >= 0)
            meanwhile.positions[Parts.part(place)].set(Parts.position(place));
        else if (hasBulkLogs)
            meanwhile.ids.add(id);
    }

    /** The parts are those from the start of the pass, as it excludes their changes. */
    private VectorView afterPass(LiveChange change, Places places, VectorView last, ChangedMeanwhile meanwhile)
    {
        LiveBits.Change[] bits = bitsOf(last);
        for (int part = 0; part < bits.length; part++)
        {
            if (places.deleted[part] != null)
                places.deleted[part].forEach(bits[part]::clear);
        }
        for (int i = 0; i < places.cleared.length; i++)
        {
            long place = places.cleared[i];
            long id = change.cleared.getLong(i);
            if (place >= 0)
                bits[Parts.part(place)].clear(Parts.position(place));
            else if (last.hasBulkLogs() && !meanwhile.ids.contains(id))
                setAside.add(id);
        }
        for (int i = 0; i < places.set.length; i++)
        {
            long place = places.set[i];
            long id = change.set.getLong(i);
            if (place >= 0 && !isDeleted(meanwhile.deleted, id, place, places.parts))
                bits[Parts.part(place)].set(Parts.position(place));
            else if (place < 0 && last.hasBulkLogs() && !meanwhile.ids.contains(id))
                setAside.remove(id);
        }
        for (int part = 0; part < bits.length; part++)
        {
            LiveBits now = last.live(part);
            LiveBits.Change result = bits[part];
            BitSet kept = meanwhile.positions[part];
            for (int position = kept.nextSetBit(0); position >= 0; position = kept.nextSetBit(position + 1))
            {
                if (now.get(position))
                    result.set(position);
                else
                    result.clear(position);
            }
        }
        // the same parts in another object, so that a refresh looks again for the live vectors of what it deletes
        return withBits(last, new Parts(last.parts.segments, last.parts.recents), bits);
    }

    private static boolean isDeleted(List<DeletedRange> ranges, long id, long place, Parts parts)
    {
        for (DeletedRange range : ranges)
        {
            if (range.covers(id, parts.token(place)))
                return true;
        }
        return false;
    }

    private static LiveBits.Change[] bitsOf(VectorView view)
    {
        LiveBits.Change[] bits = new LiveBits.Change[view.parts.count()];
        for (int part = 0; part < bits.length; part++)
            bits[part] = view.live(part).change();
        return bits;
    }

    private static VectorView withBits(VectorView last, Parts parts, LiveBits.Change[] bits)
    {
        LiveBits[] live = new LiveBits[bits.length];
        for (int part = 0; part < bits.length; part++)
            live[part] = bits[part].done();
        return new VectorView(shared(last), parts, live);
    }

    /** @return the files of the view, acquired once more */
    private static FileSet shared(VectorView view)
    {
        if (!view.files.tryAcquire())
            throw new IllegalStateException("The files of the last view are closed");
        return view.files;
    }

    /** Finds what is live from the documents. */
    public interface LivenessPass
    {
        LiveChange run() throws IOException;
    }

    /**
     * Runs a liveness pass over every document whose vector can be here, also of the shards that are in no view, and
     * publishes what it found, in one view. No set of files is published meanwhile, so that an id that it finds stays where
     * it is. The shards of a view can write and refresh: what they change meanwhile is not changed back. A shard in no view
     * must not refresh from the moment that the pass takes its reader until it serves, as no view shows what the refresh
     * changes: without that the pass has to run again once the shard serves. An id of a bulk log is set or cleared only when
     * the pass names it, and not by a range.
     */
    public void liveness(LivenessPass pass) throws IOException
    {
        liveness(pass, null);
    }

    /**
     * As {@link #liveness(LivenessPass)}, with the same rule for a shard in no view, over the documents of one shard: the
     * pass changes no bit of the others.
     */
    public void livenessOf(Writer writer, LivenessPass pass) throws IOException
    {
        liveness(pass, writer);
    }

    private void liveness(LivenessPass pass, @Nullable Writer writer) throws IOException
    {
        synchronized (changing)
        {
            publishAgain();
            Map<Object, Long> reasons;
            synchronized (withoutBits)
            {
                reasons = new IdentityHashMap<>(withoutBits);
            }
            if (writer != null)
                reasons.keySet().removeIf(reason -> reason != writer);
            try
            {
                // by the publisher: a refresh is then either in the views that the pass reads, or noted
                publisher.publish(this, last -> {
                    changedMeanwhile = new ChangedMeanwhile(last.parts.count());
                    return new VectorView(shared(last), last.parts, last.copyOfLive());
                });
                Update result = new Resolved(pass.run(), changedMeanwhile);
                hook.at(Point.PASS_READ);
                publisher.publish(this, result);
            }
            finally
            {
                changedMeanwhile = null;
            }
            synchronized (withoutBits)
            {
                // not one that came meanwhile, which has another number
                reasons.forEach(withoutBits::remove);
            }
        }
    }

    /**
     * Publishes a change of the files that is durable. When that fails the next change does it first, or the next step of a
     * freeze. Guarded by {@link #changing}.
     */
    private void publishFiles(FilesChange change) throws IOException
    {
        unpublished = change;
        hook.at(Point.FILES_CHANGED);
        publisher.publish(this, change.update);
        unpublished = null;
        if (change.isFreeze)
        {
            freezes.increment();
            synchronized (counting)
            {
                progress++;
            }
        }
        if (!current.hasBulkLogs())
            setAside.clear();
        if (change.added != null)
        {
            change.added.release();
            liveAgain = null;
        }
    }

    /** Guarded by {@link #changing}. */
    private void publishAgain() throws IOException
    {
        FilesChange change = unpublished;
        if (change != null)
            publishFiles(change);
    }

    /** @return a new bulk log, listed by the manifest and by the next views */
    public VectorLog addBulkLog() throws IOException
    {
        synchronized (changing)
        {
            checkOpen();
            publishAgain();
            VectorLog log = files.newLog(VectorLog.Kind.BULK);
            commit(files.change().add(log), log);
            publishFiles(new FilesChange(last -> new VectorView(files.acquire(), last.parts, last.copyOfLive()), null,
                                         false));
            return log;
        }
    }

    /**
     * Publishes the segment made from a bulk log, in the place of the log. Its vectors are live, but for the ids that were
     * set aside since they came. When only the publication fails the segment is in the store, and is published later.
     *
     * @param takenLength the length of the log up to which its vectors are in the segment
     * @param segment its reference is taken over, unless this fails
     */
    public void publishBulk(VectorLog log, long takenLength, VectorSegment segment) throws IOException
    {
        synchronized (changing)
        {
            checkOpen();
            publishAgain();
            files.change().remove(log, takenLength).add(segment).commit();
            try
            {
                publishFiles(new FilesChange(last -> withSegment(last, files.acquire(), segment, setAside.bitsOf(segment)),
                                             null, false));
            }
            catch (Throwable t)
            {
                publishLater(segment, t);
            }
        }
    }

    /**
     * Puts a segment in the place of the one that it was made from: with new codes, with new tokens and keys, or without
     * vectors that are damaged. Every vector keeps its bit, but those that are absent from now on.
     *
     * @param segment its reference is taken over, unless this fails. It is, and this does not fail, when only the
     * publication does: then the segment is in the store, and is published later
     * @return the ids of the vectors that were live and are absent now, to be added again at once. When the publication
     * fails, those of all the vectors that are absent from now on, as any of them can be live by then
     */
    public long[] replaceSegment(VectorSegment segment) throws IOException
    {
        synchronized (changing)
        {
            checkOpen();
            publishAgain();
            LongArrayList absent = new LongArrayList();
            for (VectorSegment replaced : current.parts.segments)
            {
                if (replaced.number() == segment.number())
                    segment.forEachAbsent(ordinal -> {
                        if (!replaced.isAbsent(ordinal))
                            absent.addLong(replaced.ids().get(ordinal));
                    });
            }
            files.change().remove(segment.number()).add(segment).commit();
            LongArrayList cleared = new LongArrayList();
            try
            {
                publishFiles(new FilesChange(last -> withReplaced(last, files.acquire(), segment, cleared), null, false));
                return cleared.toLongArray();
            }
            catch (Throwable t)
            {
                publishLater(segment, t);
                return absent.toLongArray();
            }
        }
    }

    private void publishLater(VectorSegment segment, Throwable failure)
    {
        logger.error("The segment {} cannot be published yet", segment.number(), failure);
        JVMStabilityInspector.inspectThrowable(failure);
        builds.signal();
    }

    /** @param cleared gets the ids of the vectors that are not live any more */
    private static VectorView withReplaced(VectorView last, FileSet files, VectorSegment segment, LongArrayList cleared)
    {
        List<VectorSegment> segments = new ArrayList<>(last.parts.segments);
        LiveBits[] live = last.copyOfLive();
        // also after a try that failed
        cleared.clear();
        for (int i = 0; i < segments.size(); i++)
        {
            if (segments.get(i).number() != segment.number())
                continue;
            segments.set(i, segment);
            LiveBits before = live[i];
            LiveBits.Change change = before.change();
            segment.forEachAbsent(ordinal -> {
                change.clear(ordinal);
                if (before.get(ordinal))
                    cleared.addLong(segment.ids().get(ordinal));
            });
            live[i] = change.done();
        }
        Parts parts = new Parts(segments, last.parts.recents);
        // one that was added again already is live where it is now
        cleared.removeIfLong(id -> {
            long place = parts.find(id);
            if (place < 0)
                return false;
            LiveBits.Change change = live[Parts.part(place)].change();
            change.set(Parts.position(place));
            live[Parts.part(place)] = change.done();
            return true;
        });
        return new VectorView(files, parts, live);
    }

    private static VectorView withSegment(VectorView last, FileSet files, VectorSegment segment, LiveBits bits)
    {
        List<VectorSegment> segments = new ArrayList<>(last.parts.segments);
        segments.add(segment);
        List<LiveBits> live = new ArrayList<>(List.of(last.copyOfLive()));
        live.add(segments.size() - 1, bits);
        return new VectorView(files, new Parts(segments, last.parts.recents), live.toArray(new LiveBits[0]));
    }

    /** @return the files, for the writers of bulk logs; who changes their set holds {@link #changing} */
    VectorStoreFiles files()
    {
        return files;
    }

    // What the threads of the builds do

    /** A vector that one thread inserts. */
    static final class Insertion
    {
        final RecentGraph graph;
        final int position;

        private Insertion(RecentGraph graph, int position)
        {
            this.graph = graph;
            this.position = position;
        }
    }

    /**
     * @param onlyFrozen whether the graph that takes writes gets no vector now
     * @return the next vector to {@link #insert}, of the oldest graph that has some; {@code null} when there is none
     */
    @Nullable
    Insertion nextInsertion(boolean onlyFrozen)
    {
        VectorView view = acquireOpen();
        try
        {
            List<RecentGraph> recents = view.parts.recents;
            for (int i = 0; i < recents.size() - (onlyFrozen ? 1 : 0); i++)
            {
                RecentGraph graph = recents.get(i);
                int position = graph.takeQueued();
                if (position < 0)
                    continue;
                if (!graph.tryAcquire())
                    throw new IllegalStateException("A graph of the last view is closed");
                return new Insertion(graph, position);
            }
            return null;
        }
        finally
        {
            view.release();
        }
    }

    void insert(Insertion insertion) throws IOException
    {
        try
        {
            if (!insertion.graph.insert(insertion.position))
            {
                lostVectors.increment();
                noSpamLogger.error("The record of a vector in {} is damaged, and the vector is lost: {} since the start",
                                   insertion.graph.log().path(), lostVectors.sum());
            }
            countQueued(-1);
        }
        finally
        {
            insertion.graph.release();
        }
    }

    /** @return the heap of the graph that takes writes */
    long activeBytes()
    {
        return active.size() == 0 ? 0 : active.bytes();
    }

    boolean isActiveAtLimit()
    {
        return activeBytes() >= limits.freezeBytes || active.size() >= limits.freezeVectors;
    }

    /** @return the oldest graph that takes no writes any more, {@code null} when there is none */
    @Nullable
    private RecentGraph oldestFrozen()
    {
        List<RecentGraph> recents = current.parts.recents;
        return recents.size() > 1 ? recents.get(0) : null;
    }

    boolean hasFrozen()
    {
        return oldestFrozen() != null;
    }

    /**
     * @return whether {@link #finishFreeze} has something to do: a frozen graph has all its vectors, and can become a
     * segment, or the last one was not published
     */
    boolean canEndFreeze()
    {
        RecentGraph oldest = oldestFrozen();
        return unpublished != null || oldest != null && oldest.queued() == 0;
    }

    /**
     * Begins a freeze: a new log and a new graph get the writes from now on. Their bits do not change: the view only gets
     * an empty graph more.
     */
    void startFreeze() throws IOException
    {
        synchronized (changing)
        {
            checkNotStopped();
            publishAgain();
            RecentGraph next = newGraph();
            try
            {
                // the log is not synced: until its segment replaces it, the commits of the shards do that when they need it
                synchronized (appending)
                {
                    publisher.publish(this, last -> withRecent(last, files.acquire(), next));
                    active.freeze();
                    active = next;
                }
                unusedLog = null;
            }
            finally
            {
                next.release();
            }
        }
    }

    /** @return whether the store has failed and its last view still has recent graphs, for {@link #giveRecentsUp} */
    boolean hasRecentsToGiveUp()
    {
        return hasFailed() && !current.parts.recents.isEmpty();
    }

    /**
     * Publishes a view without the recent graphs of a store that has failed, which gives their space back once no older view
     * has them. Their logs stay, for a restart. To be called while no other thread of the builds works for the store.
     */
    void giveRecentsUp() throws IOException
    {
        synchronized (changing)
        {
            checkNotStopped();
            publishAgain();
            if (liveAgain != null)
                liveAgain.release();
            liveAgain = null;
            // no thread adds to the last graph any more
            synchronized (appending)
            {
                publisher.publish(this, last -> {
                    LiveBits[] live = Arrays.copyOf(last.copyOfLive(), last.parts.segments.size());
                    return new VectorView(shared(last), new Parts(last.parts.segments, List.of()), live);
                });
            }
            synchronized (counting)
            {
                queued = 0;
            }
        }
    }

    private static VectorView withRecent(VectorView last, FileSet files, RecentGraph graph)
    {
        List<RecentGraph> recents = new ArrayList<>(last.parts.recents);
        recents.add(graph);
        List<LiveBits> live = new ArrayList<>(List.of(last.copyOfLive()));
        live.add(LiveBits.NONE);
        return new VectorView(files, new Parts(last.parts.segments, recents), live.toArray(new LiveBits[0]));
    }

    /**
     * Ends the freeze of the oldest graph: writes its segment, and publishes it in the place of the graph and its log.
     */
    void finishFreeze() throws IOException
    {
        long start = nanoTime();
        RecentGraph graph;
        synchronized (changing)
        {
            checkNotStopped();
            if (unpublished != null)
            {
                publishAgain();
                return;
            }
            graph = oldestFrozen();
            if (graph == null || !graph.tryAcquire())
                throw new IllegalStateException("No graph of " + files.directory() + " is frozen");
        }
        try
        {
            writeFrozen(graph);
        }
        finally
        {
            graph.release();
            freezeNanos.add(nanoTime() - start);
        }
    }

    private void checkNotStopped()
    {
        if (isClosed)
            throw new OperationStoppedException();
    }

    private void writeFrozen(RecentGraph graph) throws IOException
    {
        // in this order: who forgets an id that waits has said before that the bits are missing, and who ends that, or
        // shows the id, has set its bit before
        LongHashSet waiting = new LongHashSet();
        for (Writer writer : writers)
            writer.forEachWaiting(waiting::add);
        hook.at(Point.WAITING_READ);
        boolean isEveryVectorKept;
        synchronized (withoutBits)
        {
            isEveryVectorKept = !withoutBits.isEmpty();
        }
        LiveBits before = liveOf(graph);
        BitSet lost = graph.lost();
        BitSet leftOut = (BitSet) lost.clone();
        for (int position = 0; position < graph.size(); position++)
        {
            long id = graph.id(position);
            // a try that failed can have moved it
            if (isInLaterGraph(id)
                || !isEveryVectorKept && !before.get(position) && !waiting.contains(id)
                   && !held.isHeld(id, graph.token(position)))
                leftOut.set(position);
        }
        FrozenVectors vectors = new FrozenVectors(graph, leftOut, () -> isClosed);
        VectorSegment segment = vectors.size() == 0
                                ? null
                                : files.newSegment(vectors, graph.finished(leftOut)).nodes(vectors).write();
        boolean isCommitted = false;
        try
        {
            hook.at(Point.SEGMENT_WRITTEN);
            LiveBits bits = vectors.bitsOf(before);
            synchronized (changing)
            {
                checkNotStopped();
                IntArrayList back = new IntArrayList();
                liveOf(graph).forEach(position -> {
                    if (leftOut.get(position) && !lost.get(position))
                        back.addInt(position);
                });
                RecentGraph later = appendAgain(graph, back);
                hook.at(Point.LIVE_AGAIN_WRITTEN);
                VectorStoreFiles.Change change = files.change().remove(graph.log(), graph.frozenLength());
                if (segment != null)
                    change.add(segment);
                change.commit();
                isCommitted = true;
                publishFiles(new FilesChange(last -> withoutRecent(last, graph, segment, vectors, before, bits, back, later),
                                             later, true));
            }
        }
        finally
        {
            if (!isCommitted && segment != null)
                segment.release();
        }
    }

    /** @return whether an earlier try to end the freeze has written the vector to another log */
    private boolean isInLaterGraph(long id)
    {
        RecentGraph later = liveAgain;
        return active.find(id) >= 0 || later != null && later.find(id) >= 0;
    }

    private LiveBits liveOf(RecentGraph graph)
    {
        VectorView view = acquireOpen();
        try
        {
            return view.live(view.parts.segments.size() + view.parts.recents.indexOf(graph));
        }
        finally
        {
            view.release();
        }
    }

    /**
     * Writes the vectors that the segment leaves out and that are live again to another log, under their ids, before the one
     * that has them is removed: to that which takes writes, or to one of their own when they are more than the queue may
     * have. These wait for their insertion too: until it is done the shards wait, and every search scores them one by one.
     * That many come back only when a liveness pass has found them. Guarded by {@link #changing}.
     *
     * @return the graph of a log of their own, {@code null} when they have none
     */
    @Nullable
    private RecentGraph appendAgain(RecentGraph graph, IntArrayList positions) throws IOException
    {
        if (positions.isEmpty() && liveAgain == null)
            return null;
        if (positions.size() > limits.insertQueue && liveAgain == null)
        {
            liveAgain = newGraph();
            unusedLog = null;
        }
        RecentGraph later = liveAgain;
        if (later == null)
        {
            synchronized (appending)
            {
                appendAgain(graph, positions, active);
                active.log().sync();
            }
        }
        else
        {
            appendAgain(graph, positions, later);
            later.log().sync();
            later.freeze();
        }
        builds.signal();
        return later;
    }

    private void appendAgain(RecentGraph graph, IntArrayList positions, RecentGraph target) throws IOException
    {
        for (int i = 0; i < positions.size(); i++)
        {
            int position = positions.getInt(i);
            long id = graph.id(position);
            if (isInLaterGraph(id))
                continue;
            long token = graph.token(position);
            Bytes key = graph.key(position);
            boolean isUnitLength = graph.isUnitLength(position);
            // the stored one, which is not to be encoded again
            queue(target, id, token, key, true, isUnitLength,
                  target.log().append(id, token, key, graph.stored(position), isUnitLength));
        }
    }

    private VectorView withoutRecent(VectorView last, RecentGraph graph, @Nullable VectorSegment segment,
                                     FrozenVectors vectors, LiveBits before, LiveBits bits, IntArrayList back,
                                     @Nullable RecentGraph later)
    {
        int part = last.parts.segments.size() + last.parts.recents.indexOf(graph);
        LiveBits now = last.live(part);
        List<RecentGraph> recents = new ArrayList<>(last.parts.recents);
        recents.remove(graph);
        List<LiveBits> live = new ArrayList<>(List.of(last.copyOfLive()));
        live.remove(part);
        List<VectorSegment> segments = new ArrayList<>(last.parts.segments);
        if (segment != null)
        {
            live.add(segments.size(), vectors.update(bits, before, now));
            segments.add(segment);
        }
        if (later != null)
        {
            // before the one that takes writes, which is the last
            recents.add(recents.size() - 1, later);
            live.add(live.size() - 1, LiveBits.NONE);
        }
        for (int i = recents.size() - (later == null ? 1 : 2); i < recents.size(); i++)
        {
            RecentGraph target = recents.get(i);
            LiveBits.Change change = live.get(segments.size() + i).change();
            for (int j = 0; j < back.size(); j++)
            {
                int position = target.find(graph.id(back.getInt(j)));
                if (position >= 0 && now.get(back.getInt(j)))
                    change.set(position);
            }
            live.set(segments.size() + i, change.done());
        }
        return new VectorView(files.acquire(), new Parts(segments, recents), live.toArray(new LiveBits[0]));
    }

    /**
     * Waits for the threads that work for the store, and gives its files back. To be called once no shard writes and after
     * the publisher is closed. A view that a search still holds can be used until it is released.
     */
    @Override
    public void close()
    {
        synchronized (appending)
        {
            if (isClosed)
                return;
            isClosed = true;
        }
        builds.remove(this);
        synchronized (changing)
        {
            current.release();
            if (liveAgain != null)
                liveAgain.release();
            files.close();
        }
    }

    @Override
    public String toString()
    {
        return "the vector store " + files.directory();
    }
}
