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
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.LongConsumer;

import javax.annotation.Nullable;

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

    /** What bounds the recent graphs of a store. */
    public static final class Limits
    {
        public static final int DEFAULT_INSERT_QUEUE = 5000;
        public static final int DEFAULT_FREEZE_VECTORS = 500_000;

        final int insertQueue;
        final long freezeBytes;
        final int freezeVectors;

        /**
         * @param insertQueue how many vectors wait for their insertion when the store counts as full: every search scores
         * each of them
         * @param freezeBytes the heap of a graph from which it is frozen; {@link VectorBuilds} also freezes the largest one
         * when all those of the node take half of their space
         * @param freezeVectors the vectors of a log from which its graph is frozen
         */
        public Limits(int insertQueue, long freezeBytes, int freezeVectors)
        {
            this.insertQueue = insertQueue;
            this.freezeBytes = freezeBytes;
            this.freezeVectors = freezeVectors;
        }
    }

    /** Makes the next view of a store from the last one. */
    public interface Update
    {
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

    /** Says which vectors without a live bit a freeze has to keep. Asked when the freeze starts. */
    public interface HeldVectors
    {
        /** Everything is kept: the last commit of a shard can still name any id. */
        HeldVectors ALL = (id, token) -> true;

        /** @return whether a restart can find a document that names the id */
        boolean isHeld(long id, long token);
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
    private volatile Publisher publisher = new Publisher()
    {
        @Override
        public synchronized void publish(VectorStore store, Update update) throws IOException
        {
            replace(next(update));
        }
    };
    /** Written by the publisher, one thread at a time. */
    private volatile VectorView current;
    private volatile boolean isClosed;

    private final Object counting = new Object();
    /** Of every recent graph. Guarded by {@link #counting}, as the writes of the next. */
    private int queued;
    private volatile boolean isFull;
    private volatile long lastProgressNanos = nanoTime();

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
            try
            {
                for (VectorSegment segment : opened.segments())
                {
                    checkReady(segment);
                    LongColumn column = segment.ids();
                    checkAllocated(column.get(column.size() - 1));
                }
                for (VectorLog log : opened.logs())
                {
                    checkReady(log);
                    if (log.kind() != VectorLog.Kind.RECENT)
                    {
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
            graph.add(record.id, record.token, record.key, position);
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
    }

    public VectorIds ids()
    {
        return ids;
    }

    /**
     * Writes a vector into the log and queues it. Before this call the {@link Writer} gives its id, so that no freeze
     * takes it for a vector without a document. It is durable after the next {@link #sync}.
     */
    public void add(long id, long token, Bytes key, VectorFloat<?> vector) throws IOException
    {
        synchronized (appending)
        {
            checkOpen();
            append(id, token, key, vector);
        }
        builds.signal();
    }

    /** Guarded by {@link #appending}. */
    private void append(long id, long token, Bytes key, VectorFloat<?> vector) throws IOException
    {
        long record = active.log().append(id, token, key, vector);
        active.add(id, token, key, record);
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
                lastProgressNanos = nanoTime();
            queued += change;
            if (queued >= limits.insertQueue)
            {
                isFull = true;
            }
            else if (isFull && queued <= limits.insertQueue / 2)
            {
                isFull = false;
                mayGoOn = true;
            }
        }
        if (mayGoOn)
        {
            for (Writer writer : writers)
                writer.mayGoOn();
        }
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

    /** @return of the vectors that the store has, those that are not live, in percent */
    public int deadPercent()
    {
        VectorView view = current;
        long stored = view.storedVectors();
        return stored == 0 ? 0 : (int) (100 * (stored - view.liveVectors()) / stored);
    }

    /** @return when a vector was inserted last, or came to an empty queue after it */
    public long lastProgressNanos()
    {
        return lastProgressNanos;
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
     * a commit, and before this commit is durable.
     */
    public void sync() throws IOException
    {
        VectorView view = acquire();
        try
        {
            for (VectorLog log : view.files.logs())
                log.sync();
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
            checkOpen();
        }
    }

    /**
     * For the publisher.
     *
     * @return the next view, not published yet, with a reference for {@link #replace}
     */
    public VectorView next(Update update) throws IOException
    {
        checkOpen();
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
    public Update resolve(LiveChange change)
    {
        VectorView view = acquire();
        try
        {
            Places found = new Places(change, view);
            return last -> apply(change, last.parts == found.parts ? found : new Places(change, last), last);
        }
        finally
        {
            view.release();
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

    private VectorView apply(LiveChange change, Places places, VectorView last)
    {
        boolean hasBulkLogs = last.hasBulkLogs();
        LiveBits.Change[] bits = new LiveBits.Change[places.parts.count()];
        for (int part = 0; part < bits.length; part++)
        {
            bits[part] = last.live(part).change();
            if (places.deleted[part] != null)
                places.deleted[part].forEach(bits[part]::clear);
        }
        if (hasBulkLogs)
        {
            for (DeletedRange range : change.deleted)
                setAside.add(range);
        }
        for (int i = 0; i < places.cleared.length; i++)
        {
            long place = places.cleared[i];
            if (place >= 0)
                bits[Parts.part(place)].clear(Parts.position(place));
            else if (hasBulkLogs)
                setAside.add(change.cleared.getLong(i));
        }
        for (int i = 0; i < places.set.length; i++)
        {
            long place = places.set[i];
            if (place >= 0)
                bits[Parts.part(place)].set(Parts.position(place));
            else if (hasBulkLogs)
                setAside.remove(change.set.getLong(i));
        }
        LiveBits[] live = new LiveBits[bits.length];
        for (int part = 0; part < bits.length; part++)
            live[part] = bits[part].done();
        return new VectorView(shared(last), last.parts, live);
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
     * Runs a liveness pass and publishes what it found, in one view. No set of files is published meanwhile, so that an id
     * that it finds stays where it is, and no freeze leaves out a vector that it makes live.
     */
    public void liveness(LivenessPass pass) throws IOException
    {
        synchronized (changing)
        {
            publisher.publish(this, resolve(pass.run()));
        }
    }

    /** @return a new bulk log, listed by the manifest and by the next views */
    public VectorLog addBulkLog() throws IOException
    {
        synchronized (changing)
        {
            checkOpen();
            VectorLog log = files.newLog(VectorLog.Kind.BULK);
            commit(files.change().add(log), log);
            publisher.publish(this, last -> new VectorView(files.acquire(), last.parts, last.copyOfLive()));
            return log;
        }
    }

    /**
     * Publishes the segment made from a bulk log, in the place of the log. Its vectors are live, but for the ids that were
     * set aside since they came.
     *
     * @param takenLength the length of the log up to which its vectors are in the segment
     * @param segment its reference is taken over, unless this fails
     */
    public void publishBulk(VectorLog log, long takenLength, VectorSegment segment) throws IOException
    {
        synchronized (changing)
        {
            checkOpen();
            files.change().remove(log, takenLength).add(segment).commit();
            publisher.publish(this, last -> {
                VectorView next = withSegment(last, files.acquire(), segment, setAside.bitsOf(segment));
                if (!next.hasBulkLogs())
                    setAside.clear();
                return next;
            });
        }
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
            insertion.graph.insert(insertion.position);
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

    /** @return whether a frozen graph has all its vectors, and can become a segment */
    boolean isFrozenComplete()
    {
        RecentGraph oldest = oldestFrozen();
        return oldest != null && oldest.queued() == 0;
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
            // most of it, without the writers waiting; before the new log is there, which a failure would leave behind
            active.log().sync();
            RecentGraph next = newGraph(addLog());
            try
            {
                synchronized (appending)
                {
                    active.log().sync();
                    publisher.publish(this, last -> withRecent(last, files.acquire(), next));
                    active.freeze();
                    active = next;
                }
            }
            finally
            {
                next.release();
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
        RecentGraph graph;
        synchronized (changing)
        {
            graph = oldestFrozen();
            if (graph == null || !graph.tryAcquire())
                throw new IllegalStateException("No graph of " + files.directory() + " is frozen");
        }
        try
        {
            while (!writeFrozen(graph))
                logger.debug("The vectors that the segment of {} leaves out are live again: it is made again",
                             graph.log().path());
        }
        finally
        {
            graph.release();
        }
    }

    private void checkNotStopped()
    {
        if (isClosed)
            throw new OperationStoppedException();
    }

    /** @return whether the segment is published; {@code false} when it leaves out too many vectors that are live now */
    private boolean writeFrozen(RecentGraph graph) throws IOException
    {
        // before the bits: an id that does not wait any more has its bit then
        LongHashSet waiting = new LongHashSet();
        for (Writer writer : writers)
            writer.forEachWaiting(waiting::add);
        LiveBits before = liveOf(graph);
        BitSet leftOut = new BitSet();
        for (int position = 0; position < graph.size(); position++)
        {
            long id = graph.id(position);
            if (!before.get(position) && !waiting.contains(id) && !held.isHeld(id, graph.token(position)))
                leftOut.set(position);
        }
        FrozenVectors vectors = new FrozenVectors(graph, leftOut, () -> isClosed);
        VectorSegment segment = vectors.size() == 0
                                ? null
                                : files.newSegment(vectors, graph.finished(leftOut)).nodes(vectors).write();
        boolean isPublished = false;
        try
        {
            LiveBits bits = vectors.bitsOf(before);
            synchronized (changing)
            {
                checkNotStopped();
                // only a liveness pass can have done it, and none runs now
                IntArrayList back = new IntArrayList();
                liveOf(graph).forEachChange(before, position -> {
                    if (leftOut.get(position))
                        back.addInt(position);
                });
                if (back.size() > limits.insertQueue)
                    return false;
                if (!back.isEmpty())
                    appendAgain(graph, back);
                VectorStoreFiles.Change change = files.change().remove(graph.log(), graph.frozenLength());
                if (segment != null)
                    change.add(segment);
                change.commit();
                isPublished = true;
                publisher.publish(this, last -> withoutRecent(last, graph, segment, vectors, before, bits, back));
            }
        }
        finally
        {
            if (!isPublished && segment != null)
                segment.release();
        }
        return true;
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

    /** The vectors go to the log that takes writes, under their ids, before the one that has them is removed. */
    private void appendAgain(RecentGraph graph, IntArrayList positions) throws IOException
    {
        synchronized (appending)
        {
            for (int i = 0; i < positions.size(); i++)
            {
                int position = positions.getInt(i);
                // a try that failed after this can have done it
                if (active.find(graph.id(position)) < 0)
                    append(graph.id(position), graph.token(position), graph.key(position), graph.vector(position));
            }
            active.log().sync();
        }
        builds.signal();
    }

    private VectorView withoutRecent(VectorView last, RecentGraph graph, @Nullable VectorSegment segment,
                                     FrozenVectors vectors, LiveBits before, LiveBits bits, IntArrayList back)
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
        if (!back.isEmpty())
        {
            int newest = live.size() - 1;
            RecentGraph target = recents.get(recents.size() - 1);
            LiveBits.Change change = live.get(newest).change();
            for (int i = 0; i < back.size(); i++)
            {
                if (now.get(back.getInt(i)))
                    change.set(target.find(graph.id(back.getInt(i))));
            }
            live.set(newest, change.done());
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
            files.close();
        }
    }

    @Override
    public String toString()
    {
        return "the vector store " + files.directory();
    }
}
