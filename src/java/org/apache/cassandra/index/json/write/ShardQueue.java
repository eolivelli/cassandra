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

package org.apache.cassandra.index.json.write;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BooleanSupplier;
import java.util.function.LongPredicate;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.json.document.DocumentBuilder;
import org.apache.cassandra.index.json.document.DocumentSettings;
import org.apache.cassandra.index.json.document.DocumentStamp;
import org.apache.cassandra.index.json.document.PathIndexValues;
import org.apache.cassandra.index.json.document.PathIndexer;
import org.apache.cassandra.index.json.engine.AppliedBatch;
import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.DocumentDescription;
import org.apache.cassandra.index.json.engine.DocumentKey;
import org.apache.cassandra.index.json.engine.DocumentUpdate;
import org.apache.cassandra.index.json.engine.ShardEngine;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.ShardRole;
import org.apache.cassandra.index.json.engine.ShardStatistics;
import org.apache.cassandra.index.json.engine.StoredDocument;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.index.json.model.DocumentVersion;
import org.apache.cassandra.index.json.shard.DirectoryViews;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.index.json.shard.ShardSlices;
import org.apache.cassandra.index.json.space.ParseBounds;
import org.apache.cassandra.index.json.vector.VectorStore;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.concurrent.CountDownLatch;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * The queue of one shard, which the indexer threads drain.
 * <p>
 * Entries are put in buckets by the hash of their key, and a bucket in the lanes of {@link Lane}. The shard is divided
 * in parts, each a set of buckets that one thread drains at a time, so the entries of a key are applied in their order
 * in a lane without a lock of the key. Every lane keeps its entries in their order of arrival, also those moved to it
 * and those given back. A serving shard has one part, or two above half of the target size; a shard
 * being built as many as there are idle threads. The division changes only when no part is taken, so no entry of the
 * shard is in flight: a key never moves to a thread while another still applies an entry of it. All the parts share
 * the builder of the shard, so its set of dedicated paths.
 * <p>
 * Thread-safe. Queuing never waits but for the lock of the queue, which no thread holds while it applies.
 * <p>
 * The version map of the shard knows the keys written since the last refresh. Whatever removes or adds documents
 * otherwise (the removal of tokens, of matching documents or of all of them, the addition of shards) has to run
 * through the queue, behind its barrier, and then clear the map and refresh: the engine of the shard refuses them
 * meanwhile (see {@link IndexShard#writtenByQueue}).
 * <p>
 * The flush of a memtable waits until no entry of its epoch or an earlier one is queued ({@link #drained}), then
 * commits the shard ({@link #commit}); a flush that stops waiting gives the shard a gap for the epoch ({@link #gap}).
 */
public final class ShardQueue
{
    private static final Logger logger = LoggerFactory.getLogger(ShardQueue.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);

    private static final Lane[] LANES = Lane.values();
    /** The lanes that hold the live writes, and nothing else. */
    private static final Lane[] LIVE_LANES = { Lane.FLUSHING, Lane.LIVE };

    /** The indexer time over which the shares of the lanes are counted, about: the times are halved beyond it. */
    @VisibleForTesting
    static final long SHARE_WINDOW_NANOS = TimeUnit.SECONDS.toNanos(1);

    /**
     * The batches in a row that take over twice their estimated time after which the service times are measured anew.
     * A batch that writes out a segment is alone, or beside the one of another thread.
     */
    @VisibleForTesting
    static final int SLOW_BATCHES = 8;
    /** The highest that {@link #maxBuildPressure} can be. */
    private static final int MAX_BUILD_PRESSURE = 50;
    /** How far under {@code admission_high_mark} a build leaves the pressure, at least. */
    private static final int BUILD_PRESSURE_MARGIN = 10;

    /** The kinds of entries that share the indexer time of the shard. */
    @VisibleForTesting
    enum Served
    {
        LIVE, REFRESH, BUILD
    }

    private final IndexerPool pool;
    private final IndexShard shard;
    /** The engine of the shard, without the checks that keep others from changing it behind the queue. */
    private final ShardEngine engine;
    /** Replaced when the sort paths of the table change; what is made with the old one may still be applied then. */
    private volatile DocumentBuilder builder;
    private final Path shardDirectory;
    private final Path dataDirectory;
    /** Of the data directory, which each refresh publishes. */
    private final DirectoryViews views;
    /** One for each vector index of the table. */
    private final List<ShardVectors> vectors;
    private final DocumentLimits limits;
    private volatile int sortPaths;
    private final int buckets;

    /** By bucket then lane, made when first used. Guarded by this. */
    private final ArrayDeque<QueueEntry>[][] queued;
    /** Guarded by this. */
    private final Set<Long> flushingEpochs = new HashSet<>();
    /** Guarded by this. */
    private final List<Barrier> barriers = new ArrayList<>();
    /** The refresh entry of each key whose read has not started, queued or taken. Guarded by this. */
    private final Map<DecoratedKey, QueueEntry> pendingRefreshes = new HashMap<>();
    /**
     * The refresh entries whose read was not started for the threads in a data directory: queued, out of their lanes
     * until {@link IndexerPool#readResumes} changes. Guarded by this.
     */
    private final ArrayDeque<QueueEntry> waitingReads = new ArrayDeque<>();
    /**
     * {@link IndexerPool#readResumes} when {@link #waitingReads} are not to be tried before it changes: none of them
     * is left to try, or a batch of them started no read. Guarded by this.
     */
    private long triedAt = -1;
    /** Whether base reads were not started, until a batch starts all of its reads and none waits. Guarded by this. */
    private boolean hasRefusedReads;
    /** The indexer time served, by {@link Served}, decayed. Guarded by this. */
    private final long[] servedNanos = new long[Served.values().length];
    /** The barriers of {@link #drained}, whose sequence is an epoch. Guarded by this. */
    private final List<Barrier> epochBarriers = new ArrayList<>();
    /**
     * The entries queued and taken, by epoch, those of {@link #waitingReads} left out. Guarded by this.
     */
    private final EpochCounts pendingEpochs = new EpochCounts();
    /** Set when {@link #pendingEpochs} misses an entry that leaves: the shard fails. Written under this. */
    @Nullable
    private volatile IllegalStateException inconsistency;
    /** The epochs whose writes the shard misses, see {@link #gap}. Guarded by this. */
    private final Set<Long> gaps = new HashSet<>();
    /** The epochs that ended while the shard held entries of theirs, see {@link #notCommitted}. Guarded by this. */
    private final Set<Long> endedEpochs = new HashSet<>();
    /** By part, the entries taken and not yet released or given back. Guarded by this. */
    private final List<QueueEntry>[] takenEntries;
    /**
     * The entries that the service time of an entry is measured over, by {@link Served}, decayed with
     * {@link #measuredNanos}: under half an entry the kind is not measured. Guarded by this.
     */
    private final double[] measuredEntries = new double[Served.values().length];
    /** The indexer time of {@link #measuredEntries}, see {@link #addMeasured}. Guarded by this. */
    private final double[] measuredNanos = new double[Served.values().length];
    /** The batches in a row, the last one included, that took over twice their estimated time. Guarded by this. */
    private int slowBatches;
    /** The service time of an entry of a kind that is not measured. Guarded by this. */
    private double unmeasuredNanos = IndexerPool.UNMEASURED_SERVICE_NANOS;
    /**
     * The entries queued or taken and not applied or dropped yet, by {@link Served}, those of {@link #waitingReads}
     * left out: no thread can apply them. Guarded by this.
     */
    private final long[] heldEntries = new long[Served.values().length];
    /**
     * The indexer time that one thread needs to apply {@link #heldEntries}. Written under this, read without it by the
     * writes.
     */
    private volatile long drainNanos;
    /** When a batch left the queue last, or an entry came to an empty queue after it. Written under this. */
    private volatile long lastMoveNanos;
    /**
     * Whether the merge backlog makes the shard count as full, see {@link #updateBacklog}. Written by one thread at a
     * time.
     */
    private volatile boolean backlogFull;
    /** Whether the merge backlog is above the effective limit. */
    private volatile boolean backlogOverLimit;
    /** Whether the merge backlog is above 1.5 times the effective limit, which is full pressure. */
    private volatile boolean backlogClosesAdmission;
    /** The statistics of the shard as last measured, see {@link #updateBacklog}. Written under this. */
    private volatile ShardStatistics statistics;
    /** How many truncates have emptied the shard: what was measured before the last one is out of date. */
    private volatile long truncates;
    /** How many truncates of the shard have started. Guarded by this. */
    private long startedTruncates;
    /** The least pressure of the shard, for tests. */
    private volatile int pressureFloor;
    /**
     * No live write that the shard holds was queued before this time of the {@link WaitClock}: when the oldest one was
     * queued, as last looked for. Written under this, read without it by the writes.
     */
    private volatile long noLiveWriteBefore;
    /** How long the oldest live write had waited, as last {@linkplain #measure measured}. */
    private volatile long measuredWaitNanos;
    /** The least time that the oldest live write counts as having waited, for tests. */
    private volatile long liveWaitFloorNanos;
    /** By part, the bucket that the next batch starts with. Guarded by this. */
    private final int[] nextBucket;
    /** By part. Guarded by this. */
    private final boolean[] taken;
    /** Since when no thread takes a part as a vector store is full, 0 when it is not. Guarded by this. */
    private long waitsForVectorsSince;
    /** The time that the shard waited for a vector store and that no batch counts yet. Guarded by this. */
    private long waitedForVectorsNanos;
    /** Every such time that has ended. Guarded by this. */
    private long allWaitedForVectorsNanos;
    /** Guarded by this. */
    private long nextSequence = 1;
    /** Guarded by this. */
    private int queuedCount;
    /** Guarded by this. */
    private int inFlight;
    /** Guarded by this. */
    private int parts = 1;
    /** Guarded by this. */
    private int takenParts;
    /** Guarded by this. */
    private boolean failed;
    /** What {@link #fail} got, null for a shard that has not failed. Guarded by this. */
    @Nullable
    private Throwable failure;
    /** Guarded by this. */
    private boolean closed;
    /** Set while a truncate empties the shard: no thread takes an entry. Guarded by this. */
    private boolean truncating;
    /**
     * Whether an entry was dropped since the shard was last emptied or had all its rows built. Written under this,
     * before the entry leaves the queue.
     */
    private volatile boolean missesWrites;
    /** The entries of builds queued so far. */
    private final LongAdder builtEntries = new LongAdder();
    /** Whether the pool was told of entries that no thread looked at since. Guarded by this. */
    private boolean signalled;
    /** The bytes of the shard on disk, as measured last. */
    private volatile long diskBytes;
    private final LongAdder rejectedDocuments = new LongAdder();
    private final LongAdder failedMeasures = new LongAdder();
    private final LongAdder failedReads = new LongAdder();
    private final VersionMap versions = new VersionMap();
    private final Object refreshLock = new Object();
    /** The batches that changed the shard so far. */
    private final AtomicLong appliedChanges = new AtomicLong();
    /** The changes that the last commit of {@link #commit} holds. Written under the commit lock. */
    private volatile long committedChanges;
    private final Object commitLock = new Object();
    /** The bytes of the keys and values that the batches which changed the shard applied since the last refresh. */
    private final AtomicLong pendingBytes = new AtomicLong();
    /** {@link #appliedChanges} when the last refresh started. Written under the refresh lock. */
    private volatile long appliedAtRefresh;
    /**
     * The batches with an entry that stands for a write (see {@link #standsForWrite}), those that changed nothing
     * included: what another batch had applied before can be the row of the write.
     */
    private final AtomicLong appliedWrites = new AtomicLong();
    /** {@link #appliedWrites} when the last refresh started. Written under the refresh lock. */
    private volatile long writesAtRefresh;
    /** See {@link #visibleBefore()}. */
    private final AtomicLong visibleBefore = new AtomicLong(nanoTime());
    /** The queues of the table, which take the refresh entries; set once they open, before the first entry. */
    private volatile TableQueues table;

    /**
     * @param settings what the indexes of the table say about the documents
     * @param shardDirectory the directory of the shard, as given to its engine
     * @param dataDirectory the data directory that holds it
     * @param views of this data directory
     * @param sortPaths the sort paths of the table
     */
    public ShardQueue(IndexerPool pool,
                      IndexShard shard,
                      DocumentSettings settings,
                      Path shardDirectory,
                      Path dataDirectory,
                      DirectoryViews views,
                      DocumentLimits limits,
                      int sortPaths)
    {
        this(pool, shard, settings, shardDirectory, dataDirectory, views, List.of(), limits, sortPaths);
    }

    /**
     * @param vectors one for each vector index of the settings, over the stores that {@code views} publishes
     */
    @SuppressWarnings("unchecked")
    public ShardQueue(IndexerPool pool,
                      IndexShard shard,
                      DocumentSettings settings,
                      Path shardDirectory,
                      Path dataDirectory,
                      DirectoryViews views,
                      List<ShardVectors> vectors,
                      DocumentLimits limits,
                      int sortPaths)
    {
        this.pool = pool;
        this.shard = shard;
        this.engine = shard.writtenByQueue();
        // one builder, so one set of dedicated paths, for all the parts
        this.builder = new DocumentBuilder(settings, shard.dedicatedPaths());
        this.shardDirectory = shardDirectory;
        this.dataDirectory = dataDirectory;
        this.views = views;
        this.vectors = List.copyOf(vectors);
        if (!vectors.isEmpty())
        {
            Set<String> nonces = new HashSet<>();
            for (ShardVectors index : vectors)
            {
                nonces.add(index.nonce());
                index.whenStoreHasRoom(pool::signal);
            }
            shard.maintainVectors(nonces, this::syncVectors);
        }
        this.limits = limits;
        this.sortPaths = sortPaths;
        this.buckets = pool.threads();
        this.queued = new ArrayDeque[buckets][];
        this.nextBucket = new int[buckets];
        this.taken = new boolean[buckets];
        this.takenEntries = new List[buckets];
    }

    /**
     * Called once, when the queues of the table open with this one.
     */
    void openIn(TableQueues table)
    {
        Preconditions.checkState(this.table == null, "%s is open already", this);
        this.table = table;
    }

    public IndexShard shard()
    {
        return shard;
    }

    /**
     * Changes what the path indexes of the table add to the documents made from now on. An entry queued after this call
     * is applied after every document of its key made with the settings before.
     *
     * @param settings that differ from those before in their sort paths and text indexes only
     * @param sortPaths how many it has
     */
    public void changeSettings(DocumentSettings settings, int sortPaths)
    {
        this.sortPaths = sortPaths;
        // with the settings in it, so that no document is made with a part of them. An entry that parseBound counted
        // before this can have its document made after it, with more than its bound: a few documents at most
        builder = new DocumentBuilder(settings, shard.dedicatedPaths());
    }

    /** @return the settings of the documents made from now on */
    public DocumentSettings settings()
    {
        return builder.settings();
    }

    /**
     * Has the next commit of the shard name other path indexes, see {@link IndexShard#setPathIndexes}; a commit is then
     * due.
     */
    public void changePathIndexes(Map<String, String> pathIndexes)
    {
        shard.setPathIndexes(pathIndexes);
        appliedChanges.incrementAndGet();
    }

    public Range<Token> slice()
    {
        return shard.lastCommit().slice();
    }

    public Path shardDirectory()
    {
        return shardDirectory;
    }

    public Path dataDirectory()
    {
        return dataDirectory;
    }

    /** What {@link #place} did with an entry. */
    enum Placement
    {
        QUEUED,
        /** Not queued: the shard has failed or the queue is closed. */
        REFUSED,
        /** Not queued: the shard has a gap for the epoch of the entry. */
        GAP
    }

    /**
     * Queues an entry, which must be charged already. Its epoch must not change while it is queued or taken.
     *
     * @return false when the entry is not queued, see {@link #place}: the caller drops it
     */
    boolean offer(QueueEntry entry, Lane lane)
    {
        return place(entry, lane) == Placement.QUEUED;
    }

    /**
     * As {@link #offer}, with the reason why an entry is not queued, which the caller drops.
     */
    Placement place(QueueEntry entry, Lane lane)
    {
        boolean signal;
        List<QueueEntry> dropped = new ArrayList<>(0);
        synchronized (this)
        {
            if (failed || closed)
                return Placement.REFUSED;
            if (entry.epoch() != 0 && gaps.contains(entry.epoch()))
            {
                setMissesWrites(true);
                return Placement.GAP;
            }
            if (entry.kind() == QueueEntry.Kind.REFRESH)
            {
                if (coalesce(entry.key(), entry.epoch(), dropped))
                {
                    if (entry.charge != null)
                        entry.charge.release(entry.bytes());
                    entry.charge = null;
                    signal = false;
                }
                else
                {
                    pendingRefreshes.put(entry.key(), entry);
                    signal = enqueue(entry, lane);
                }
            }
            else
            {
                signal = enqueue(entry, lane);
            }
        }
        for (QueueEntry gapped : dropped)
            table.dropForGap(gapped);
        failIfInconsistent();
        if (signal)
            pool.signal();
        return Placement.QUEUED;
    }

    /** @return how many truncates of the shard have started: what a build read before the last one is not queued */
    public synchronized long startedTruncates()
    {
        return startedTruncates;
    }

    /**
     * Queues an entry of a build, which must be charged already and have no epoch. A refresh entry stands for no later
     * request of its key.
     *
     * @param truncates {@link #startedTruncates} before the row or the document was read
     * @return false when the entry is not queued: the shard has failed, the queue is closed or a truncate has started
     */
    boolean placeBuild(QueueEntry entry, long truncates)
    {
        boolean signal;
        synchronized (this)
        {
            if (failed || closed || startedTruncates != truncates)
                return false;
            signal = enqueue(entry, Lane.BUILD);
        }
        builtEntries.increment();
        failIfInconsistent();
        if (signal)
            pool.signal();
        return true;
    }

    /** @return the entries that builds have queued so far */
    public long builtEntries()
    {
        return builtEntries.sum();
    }

    /**
     * Queues an entry at the end of its lane: its enqueue time is read under the lock, so that the entries of a lane
     * are in the order of their enqueue times as well as of their sequences, see {@link #oldestWriteNanos}.
     *
     * @return whether the pool is to be signalled. Guarded by this.
     */
    private boolean enqueue(QueueEntry entry, Lane lane)
    {
        pendingEpochs.add(entry.epoch());
        entry.sequence = nextSequence++;
        entry.enqueuedNanos = nanoTime();
        entry.waitsSince = pool.waitClock().nanos();
        if (queuedCount + inFlight == 0)
            lastMoveNanos = entry.enqueuedNanos;
        entry.lane = laneOf(entry, lane);
        lane(bucketOf(entry), entry.lane).addLast(entry);
        queuedCount++;
        heldEntries[servedOf(entry).ordinal()]++;
        updateDrain();
        boolean signal = !signalled;
        signalled = true;
        return signal;
    }

    /**
     * Makes the refresh entry of the key whose read has not started stand for one more request too: it keeps its
     * enqueue time, and the lowest and the highest epoch of the writes among the requests. A request without a write
     * changes neither. An entry whose lowest epoch becomes that of a memtable being flushed moves to its lane; one
     * whose read was not started leaves a gap for that epoch instead, as the flush does not wait for it.
     *
     * @param epoch of the write of the request, 0 when none
     * @return false when the key has no such entry, the queue takes no entry any more or the shard has a gap for the
     * epoch
     */
    boolean coalesce(DecoratedKey key, long epoch)
    {
        List<QueueEntry> dropped = new ArrayList<>(0);
        boolean coalesced;
        synchronized (this)
        {
            coalesced = coalesce(key, epoch, dropped);
        }
        for (QueueEntry entry : dropped)
            table.dropForGap(entry);
        failIfInconsistent();
        return coalesced;
    }

    /**
     * See {@link #coalesce(DecoratedKey, long)}. Guarded by this.
     *
     * @param dropped receives the entries that a gap drops
     */
    private boolean coalesce(DecoratedKey key, long epoch, List<QueueEntry> dropped)
    {
        QueueEntry pending = pendingRefreshes.get(key);
        if (pending == null || failed || closed || (epoch != 0 && gaps.contains(epoch)))
            return false;
        if (epoch == 0)
            return true;
        boolean parked = waitingReads.contains(pending);
        pending.highestEpoch = Math.max(pending.highestEpoch, epoch);
        if (pending.epoch() == 0 || epoch < pending.epoch())
            lowerEpoch(pending, epoch, parked);
        if (parked && flushingEpochs.contains(epoch))
            markGap(epoch, dropped);
        return true;
    }

    /** Guarded by this. */
    private void lowerEpoch(QueueEntry pending, long epoch, boolean parked)
    {
        if (!parked)
        {
            removeEpoch(pending.epoch());
            pendingEpochs.add(epoch);
        }
        pending.setEpoch(epoch);
        Lane lane = laneOf(pending, Lane.REFRESH);
        if (pending.lane == null || pending.lane == lane)
            return;
        // one that is taken has only its lane changed, for when it is queued again
        int bucket = bucketOf(pending);
        boolean isInLane = !parked && lane(bucket, pending.lane).removeFirstOccurrence(pending);
        // one that leaves the build lane is counted with the refresh entries from now on
        if (!parked)
            heldEntries[servedOf(pending).ordinal()]--;
        pending.lane = lane;
        if (!parked)
            heldEntries[servedOf(pending).ordinal()]++;
        updateDrain();
        if (isInLane)
            insert(bucket, lane, List.of(pending));
    }

    /**
     * The read of a refresh entry starts: a later request for its key makes another entry.
     */
    private synchronized void startRead(QueueEntry entry)
    {
        pendingRefreshes.remove(entry.key(), entry);
    }

    /**
     * @return the lane of an entry: those of a memtable that is being flushed are served first. Guarded by this.
     */
    private Lane laneOf(QueueEntry entry, Lane lane)
    {
        if (!flushingEpochs.contains(entry.epoch()))
            return lane;
        if (lane == Lane.LIVE)
            return Lane.FLUSHING;
        return lane == Lane.REFRESH ? Lane.FLUSHING_REFRESH : lane;
    }

    private int bucketOf(QueueEntry entry)
    {
        return Math.floorMod(Long.hashCode(entry.key().getToken().getLongValue()), buckets);
    }

    /** Guarded by this. */
    private ArrayDeque<QueueEntry> lane(int bucket, Lane lane)
    {
        ArrayDeque<QueueEntry>[] lanes = queued[bucket];
        if (lanes == null)
        {
            lanes = new ArrayDeque[LANES.length];
            queued[bucket] = lanes;
        }
        ArrayDeque<QueueEntry> entries = lanes[lane.ordinal()];
        if (entries == null)
        {
            entries = new ArrayDeque<>();
            lanes[lane.ordinal()] = entries;
        }
        return entries;
    }

    /**
     * The entries of the memtable of this epoch, write and refresh entries, go to the lanes that are served first, also
     * those queued later, until {@link #flushed}. So do those that a thread has taken: given back, also after
     * {@link #flushed}, they return to the lanes served first, ahead of the newer entries of their keys there. The
     * shard gets a gap for the epoch when one of {@link #waitingReads} carries it (see {@link #carries}), as the flush
     * does not wait for them.
     */
    public void flushing(long epoch)
    {
        List<QueueEntry> dropped = new ArrayList<>();
        synchronized (this)
        {
            if (!flushingEpochs.add(epoch))
                return;
            moveToFlushingLanes(epoch);
            for (QueueEntry entry : waitingReads)
            {
                if (carries(entry, epoch))
                {
                    markGap(epoch, dropped);
                    break;
                }
            }
        }
        for (QueueEntry entry : dropped)
            table.dropForGap(entry);
        failIfInconsistent();
    }

    /** Guarded by this. */
    private void moveToFlushingLanes(long epoch)
    {
        for (List<QueueEntry> batch : takenEntries)
        {
            if (batch == null)
                continue;
            for (QueueEntry entry : batch)
            {
                if (entry.epoch() == epoch)
                    entry.lane = laneOf(entry, entry.lane);
            }
        }
        for (int bucket = 0; bucket < buckets; bucket++)
        {
            if (queued[bucket] == null)
                continue;
            for (Lane lane : new Lane[]{ Lane.LIVE, Lane.REFRESH })
            {
                ArrayDeque<QueueEntry> entries = queued[bucket][lane.ordinal()];
                if (entries == null)
                    continue;
                List<QueueEntry> moved = new ArrayList<>();
                Iterator<QueueEntry> iterator = entries.iterator();
                while (iterator.hasNext())
                {
                    QueueEntry entry = iterator.next();
                    if (entry.epoch() == epoch)
                    {
                        iterator.remove();
                        entry.lane = laneOf(entry, lane);
                        moved.add(entry);
                    }
                }
                insert(bucket, lane == Lane.LIVE ? Lane.FLUSHING : Lane.FLUSHING_REFRESH, moved);
            }
        }
    }

    /**
     * Puts entries in a lane by their sequence, among those that it holds.
     *
     * @param entries in the order of their sequence. Guarded by this.
     */
    private void insert(int bucket, Lane lane, List<QueueEntry> entries)
    {
        if (entries.isEmpty())
            return;
        ArrayDeque<QueueEntry> present = lane(bucket, lane);
        if (present.isEmpty() || entries.get(entries.size() - 1).sequence < present.peekFirst().sequence)
        {
            for (int i = entries.size() - 1; i >= 0; i--)
                present.addFirst(entries.get(i));
            return;
        }
        if (entries.get(0).sequence > present.peekLast().sequence)
        {
            present.addAll(entries);
            return;
        }
        ArrayDeque<QueueEntry> merged = new ArrayDeque<>(present.size() + entries.size());
        int next = 0;
        for (QueueEntry entry : present)
        {
            while (next < entries.size() && entries.get(next).sequence < entry.sequence)
                merged.addLast(entries.get(next++));
            merged.addLast(entry);
        }
        while (next < entries.size())
            merged.addLast(entries.get(next++));
        queued[bucket][lane.ordinal()] = merged;
    }

    public synchronized void flushed(long epoch)
    {
        flushingEpochs.remove(epoch);
    }

    /**
     * @return a barrier that passes once the queue holds no entry of an epoch above 0 and up to this one, queued or
     * taken by a thread, including those queued after the call. Refresh entries of epoch 0 do not hold it, nor do
     * those of {@link #waitingReads}, which leave a gap for the flushing epochs that they carry instead.
     */
    public synchronized Barrier drained(long epoch)
    {
        Barrier barrier = new Barrier(epoch, 0);
        if (pendingEpochs.anyUpTo(epoch))
            epochBarriers.add(barrier);
        else
            barrier.passed.decrement();
        return barrier;
    }

    /**
     * The shard misses writes of the epoch: its write entries queued now are dropped, and so are those queued or given
     * back later, until {@link #endEpoch}; a refresh entry is dropped only when the lowest and the highest epoch of
     * its writes are both this one, and has its lowest epoch raised to the next one when only that is this one. A
     * batch that a thread applies goes on. The dropped entries count as dropped by the queues of the table.
     */
    public void gap(long epoch)
    {
        Preconditions.checkArgument(epoch != 0, "No gap for epoch 0");
        List<QueueEntry> dropped = new ArrayList<>();
        synchronized (this)
        {
            markGap(epoch, dropped);
        }
        for (QueueEntry entry : dropped)
            table.dropForGap(entry);
        failIfInconsistent();
    }

    /**
     * The flush of the epoch does not wait for the shard to commit what it holds of it. The record of the flush says
     * so, and a start of the node before that commit builds the sstables of the flush for the shard. The entries stay
     * queued: unlike after a {@linkplain #gap gap}, the open shard misses nothing.
     */
    public synchronized void notCommitted(long epoch)
    {
        // else the listener has its gap, which says more
        if (!gaps.contains(epoch))
            table.notCommitted(this, epoch);
    }

    /**
     * @return whether the shard holds an entry of an epoch above 0 and up to this one, those of {@link #waitingReads}
     * included. Once false for an epoch whose memtable takes no write any more, it stays so
     */
    public synchronized boolean holdsUpTo(long epoch)
    {
        if (pendingEpochs.anyUpTo(epoch))
            return true;
        for (QueueEntry entry : waitingReads)
        {
            if (entry.epoch() != 0 && entry.epoch() <= epoch)
                return true;
        }
        return false;
    }

    /**
     * Gives the shard a {@linkplain #gap gap} for each epoch of its entries, queued or taken, which gives back the room
     * of those that are queued.
     */
    void gapHeldEpochs()
    {
        List<QueueEntry> dropped = new ArrayList<>();
        synchronized (this)
        {
            for (long epoch : pendingEpochs.epochs())
                markGap(epoch, dropped);
        }
        for (QueueEntry entry : dropped)
            table.dropForGap(entry);
        failIfInconsistent();
    }

    /**
     * @return whether the shard holds entries, other than refresh entries whose read was not started, and no
     * batch has left it for the given time
     */
    synchronized boolean hasStopped(long now, long nanos)
    {
        if (queuedCount - waitingReads.size() + inFlight == 0 || now - lastMoveNanos < nanos)
            return false;
        // one that waits for a vector store goes on with it
        for (ShardVectors index : vectors)
        {
            if (index.store().isFull() && now - index.store().lastProgressNanos() < nanos)
                return false;
        }
        return true;
    }

    long lastMoveNanos()
    {
        return lastMoveNanos;
    }

    /**
     * Marks the gap and applies it to the queued entries, see {@link #gap}. Guarded by this.
     *
     * @param dropped receives the entries dropped, which the caller drops from the table outside the lock
     */
    private void markGap(long epoch, List<QueueEntry> dropped)
    {
        if (!gaps.add(epoch))
            return;
        table.gapMarked(this, epoch);
        List<QueueEntry> fromLanes = new ArrayList<>();
        List<QueueEntry> raised = new ArrayList<>();
        for (ArrayDeque<QueueEntry>[] lanes : queued)
        {
            if (lanes == null)
                continue;
            for (ArrayDeque<QueueEntry> entries : lanes)
            {
                if (entries == null)
                    continue;
                Iterator<QueueEntry> iterator = entries.iterator();
                while (iterator.hasNext())
                {
                    QueueEntry entry = iterator.next();
                    if (entry.epoch() != epoch)
                        continue;
                    iterator.remove();
                    if (keptAfterGaps(entry, true))
                        raised.add(entry);
                    else
                        fromLanes.add(entry);
                }
            }
        }
        reinsert(raised);
        List<QueueEntry> parked = new ArrayList<>();
        Iterator<QueueEntry> iterator = waitingReads.iterator();
        while (iterator.hasNext())
        {
            QueueEntry entry = iterator.next();
            if (entry.epoch() == epoch && !keptAfterGaps(entry, false))
            {
                iterator.remove();
                parked.add(entry);
            }
        }
        if (waitingReads.isEmpty())
            hasRefusedReads = false;
        queuedCount -= fromLanes.size() + parked.size();
        forget(fromLanes);
        forget(parked);
        leave(fromLanes);
        leaveParked(parked);
        dropped.addAll(fromLanes);
        dropped.addAll(parked);
        // nothing would forget it later
        if (endedEpochs.contains(epoch))
            gaps.remove(epoch);
    }

    /**
     * Applies the gaps to an entry, as {@link #gap} describes: a refresh entry whose lowest epoch is raised goes back
     * to the lane of its kind. Guarded by this.
     *
     * @param counted whether the entry is in {@link #pendingEpochs}, which then counts its new epoch
     * @return false when the entry is dropped, which the caller does
     */
    private boolean keptAfterGaps(QueueEntry entry, boolean counted)
    {
        long epoch = entry.epoch();
        if (epoch == 0 || !gaps.contains(epoch))
            return true;
        if (entry.kind() != QueueEntry.Kind.REFRESH)
        {
            setMissesWrites(true);
            return false;
        }
        long raised = epoch;
        while (gaps.contains(raised))
        {
            if (raised >= entry.highestEpoch())
            {
                setMissesWrites(true);
                return false;
            }
            raised++;
        }
        entry.setEpoch(raised);
        if (entry.lane == Lane.FLUSHING_REFRESH)
            entry.lane = Lane.REFRESH;
        if (counted)
        {
            removeEpoch(epoch);
            pendingEpochs.add(raised);
            passEpochBarriers();
        }
        return true;
    }

    /**
     * @return whether the entry stands for a write of the epoch, as far as the lowest and the highest epoch of its
     * writes tell
     */
    private static boolean carries(QueueEntry entry, long epoch)
    {
        return entry.epoch() != 0 && entry.epoch() <= epoch && epoch <= Math.max(entry.epoch(), entry.highestEpoch());
    }

    /**
     * The refresh entries leave the queue before their read starts: a later request for their key makes another
     * entry. Guarded by this.
     */
    private void forget(List<QueueEntry> entries)
    {
        for (QueueEntry entry : entries)
        {
            if (entry.kind() == QueueEntry.Kind.REFRESH)
                pendingRefreshes.remove(entry.key(), entry);
        }
    }

    /** @return whether the shard has a gap for an epoch that has not ended */
    public synchronized boolean hasGaps()
    {
        return !gaps.isEmpty();
    }

    /** @return whether the shard has a gap for the epoch */
    public synchronized boolean hasGap(long epoch)
    {
        return gaps.contains(epoch);
    }

    /** @return whether the shard has a gap for an epoch above this one */
    public synchronized boolean hasGapAbove(long epoch)
    {
        for (long gap : gaps)
        {
            if (gap > epoch)
                return true;
        }
        return false;
    }

    /**
     * @return whether the shard misses an entry that was dropped, until {@link #endMisses} or a truncate: true before
     * the entry stops holding {@link #visibleBefore}, and before the table counts it as dropped
     */
    public boolean missesWrites()
    {
        return missesWrites;
    }

    /** Guarded by this. */
    private void setMissesWrites(boolean isMissing)
    {
        if (missesWrites == isMissing)
            return;
        table.missesWrites(this, isMissing);
        missesWrites = isMissing;
    }

    /**
     * An entry of a write is dropped before it is queued. The shard gets a {@linkplain #gap gap} for its epoch at the
     * same time, without which {@link #endMisses} could come between the two.
     *
     * @param epoch of the memtable of the write
     */
    void missWrite(long epoch)
    {
        List<QueueEntry> dropped = new ArrayList<>();
        synchronized (this)
        {
            setMissesWrites(true);
            markGap(epoch, dropped);
        }
        for (QueueEntry entry : dropped)
            table.dropForGap(entry);
        failIfInconsistent();
    }

    /**
     * The rows of the entries dropped are built: the shard misses none from now on, unless it has a gap for an epoch
     * that has not ended or something is left to build.
     *
     * @param isBuilt whether the rows of the epochs that have ended are visible in the shard. Asked with the lock of
     * the queue held, so that an entry dropped meanwhile is told after it
     * @return whether the shard misses no write
     */
    public synchronized boolean endMisses(BooleanSupplier isBuilt)
    {
        if (missesWrites && !failed && gaps.isEmpty() && isBuilt.getAsBoolean())
            setMissesWrites(false);
        return !missesWrites;
    }

    /**
     * The epoch has ended: its gap, if any, is forgotten.
     */
    public synchronized void endEpoch(long epoch)
    {
        gaps.remove(epoch);
        endedEpochs.removeIf(ended -> !holds(ended));
        if (holds(epoch))
            endedEpochs.add(epoch);
    }

    /** @return whether an entry has this epoch, those of {@link #waitingReads} included. Guarded by this. */
    private boolean holds(long epoch)
    {
        if (pendingEpochs.count(epoch) > 0)
            return true;
        for (QueueEntry entry : waitingReads)
        {
            if (entry.epoch() == epoch)
                return true;
        }
        return false;
    }

    /**
     * @return a barrier that passes once every entry queued before it, in any lane, has been applied or dropped and
     * given back to its space, including those taken by a thread and not yet applied
     */
    public synchronized Barrier barrier()
    {
        Barrier barrier = new Barrier(nextSequence - 1, queuedCount + inFlight);
        if (barrier.remaining > 0)
            barriers.add(barrier);
        else
            barrier.passed.decrement();
        return barrier;
    }

    /** @return how many entries the barrier still waits for */
    synchronized int remaining(Barrier barrier)
    {
        return barrier.remaining;
    }

    /** @return the entries queued and in flight */
    public synchronized int pending()
    {
        return queuedCount + inFlight;
    }

    /** @return the entries queued, by bucket then lane */
    @VisibleForTesting
    synchronized List<QueueEntry> queuedEntries()
    {
        List<QueueEntry> entries = new ArrayList<>();
        for (ArrayDeque<QueueEntry>[] lanes : queued)
        {
            if (lanes == null)
                continue;
            for (ArrayDeque<QueueEntry> lane : lanes)
            {
                if (lane != null)
                    entries.addAll(lane);
            }
        }
        return entries;
    }

    /** @return the refresh entries whose read was not started, which wait for {@link IndexerPool#readResumes} */
    @VisibleForTesting
    synchronized int waitingReads()
    {
        return waitingReads.size();
    }

    public synchronized boolean hasFailed()
    {
        return failed;
    }

    /** @return why the shard has failed, null when it has not */
    @Nullable
    synchronized Throwable failure()
    {
        return failure;
    }

    /** @return whether a truncate has started and has not emptied the shard yet */
    synchronized boolean isTruncating()
    {
        return truncating;
    }

    public synchronized boolean isClosed()
    {
        return closed;
    }

    @VisibleForTesting
    synchronized int parts()
    {
        return parts;
    }

    /**
     * Takes a part of the shard that has entries, divided again first when no part is taken.
     *
     * @param idleThreads the threads that have no work, the caller included
     * @param targetBytes the target size of a shard
     * @return the part, or -1 when none can be taken
     */
    synchronized int claim(int idleThreads, long targetBytes)
    {
        // a thread looks now: what is queued from here on is signalled again
        signalled = false;
        if (failed || closed || truncating)
            return -1;
        if (waitsForVectors())
            return -1;
        resumeReads();
        if (takenParts == 0)
        {
            int wanted = shard.engine().role() == ShardRole.BUILDING ? Math.max(1, idleThreads)
                                                                       : diskBytes > targetBytes / 2 ? 2 : 1;
            parts = Math.min(wanted, buckets);
        }
        for (int part = 0; part < parts; part++)
        {
            if (!taken[part] && hasEntries(part))
            {
                taken[part] = true;
                takenParts++;
                return part;
            }
        }
        return -1;
    }

    /**
     * @return whether a vector store of the shard is full. The threads go on with other shards, and the pool is told
     * once the store has room. Guarded by this.
     */
    private boolean waitsForVectors()
    {
        boolean isFull = false;
        for (ShardVectors index : vectors)
            isFull |= index.store().isFull();
        if (isFull && waitsForVectorsSince == 0 && queuedCount > waitingReads.size())
        {
            waitsForVectorsSince = nanoTime();
        }
        else if (!isFull && waitsForVectorsSince != 0)
        {
            long waited = nanoTime() - waitsForVectorsSince;
            waitedForVectorsNanos += waited;
            allWaitedForVectorsNanos += waited;
            waitsForVectorsSince = 0;
        }
        return isFull;
    }

    /** @return the time that the shard has waited with entries for a vector store since it is open */
    public synchronized long waitedForVectorsNanos()
    {
        return allWaitedForVectorsNanos + (waitsForVectorsSince == 0 ? 0 : nanoTime() - waitsForVectorsSince);
    }

    /** @return the time that the shard waited for a vector store since the last call: a part of its service time */
    private synchronized long takeWaitedForVectors()
    {
        long waited = waitedForVectorsNanos;
        waitedForVectorsNanos = 0;
        return waited;
    }

    /**
     * Puts a batch of the refresh entries that wait back in their lanes, those that waited longest first, once their
     * reads may start. Each is tried once for a value of {@link IndexerPool#readResumes}, and the others wait for the
     * next one when a batch starts none: so threads that come and go in a directory do not have all of them tried
     * each time. Guarded by this.
     */
    private void resumeReads()
    {
        if (waitingReads.isEmpty())
            return;
        long resumes = pool.readResumes();
        if (resumes == triedAt)
            return;
        List<QueueEntry> resumed = new ArrayList<>();
        Iterator<QueueEntry> waiting = waitingReads.iterator();
        while (waiting.hasNext() && resumed.size() < IndexerPool.MAX_BATCH)
        {
            QueueEntry entry = waiting.next();
            if (entry.notStartedAt == resumes)
                continue;
            waiting.remove();
            resumed.add(entry);
            pendingEpochs.add(entry.epoch());
            heldEntries[servedOf(entry).ordinal()]++;
        }
        if (resumed.isEmpty())
        {
            triedAt = resumes;
            return;
        }
        updateDrain();
        reinsert(resumed);
    }

    /** @return whether base reads of the shard were not started, some of which may wait still */
    synchronized boolean hasRefusedReads()
    {
        return hasRefusedReads;
    }

    /**
     * After the base reads of a batch, before those not started wait. Guarded by this.
     */
    private void readsTried(List<QueueEntry> batch, List<QueueEntry> notStarted, List<QueueEntry> unread)
    {
        int reads = 0;
        for (QueueEntry entry : batch)
        {
            if (entry.kind() == QueueEntry.Kind.REFRESH)
                reads++;
        }
        boolean started = reads > notStarted.size() + unread.size();
        if (notStarted.isEmpty())
        {
            if (started && waitingReads.isEmpty())
                hasRefusedReads = false;
            return;
        }
        // a thread that is stuck changes the counter no more: what waits for another directory is tried then. The first
        // one was tried first: the counter may have changed since
        triedAt = started || pool.hasStalled() ? -1 : notStarted.get(0).notStartedAt;
    }

    /** Guarded by this. */
    private boolean hasEntries(int part)
    {
        for (int bucket = part; bucket < buckets; bucket += parts)
        {
            if (queued[bucket] == null)
                continue;
            for (ArrayDeque<QueueEntry> lane : queued[bucket])
            {
                if (lane != null && !lane.isEmpty())
                    return true;
            }
        }
        return false;
    }

    /**
     * Takes entries of a part, in the order of the lanes, at least one, as long as the bounds of their heap fit in the
     * given bytes. Once an entry of a bucket does not fit, no entry of a later lane of the bucket is taken: it could be
     * of the same key. None is taken while a truncate empties the shard. A refresh or a build lane that goes before the
     * live one gives at most its share of the entries of a batch before the live lane, and the rest after it.
     */
    synchronized List<QueueEntry> take(int part, int maxEntries, long maxBound)
    {
        Preconditions.checkState(taken[part], "Part %s is not taken", part);
        List<QueueEntry> batch = new ArrayList<>();
        // the part was taken before the truncate started: what is queued since is for the emptied shard
        if (truncating)
        {
            takenEntries[part] = batch;
            return batch;
        }
        long[] bound = { 0 };
        int partBuckets = (buckets - part + parts - 1) / parts;
        boolean[] blocked = new boolean[partBuckets];
        Lane[] order = laneOrder();
        boolean live = false;
        for (Lane lane : order)
        {
            int limit = maxEntries;
            if (lane == Lane.LIVE)
            {
                live = true;
            }
            else if (!live && (lane == Lane.REFRESH || lane == Lane.BUILD))
            {
                int share = lane == Lane.REFRESH ? pool.refreshShare() : pool.buildShare();
                limit = Math.min(maxEntries, batch.size() + Math.max(1, maxEntries * share / 100));
            }
            take(part, partBuckets, lane, limit, maxBound, blocked, batch, bound);
        }
        // the rest of the lanes taken before the live one
        for (Lane lane : order)
        {
            if (lane == Lane.LIVE)
                break;
            if (lane == Lane.REFRESH || lane == Lane.BUILD)
                take(part, partBuckets, lane, maxEntries, maxBound, blocked, batch, bound);
        }
        nextBucket[part] = (nextBucket[part] + 1) % Math.max(1, partBuckets);
        queuedCount -= batch.size();
        inFlight += batch.size();
        takenEntries[part] = batch;
        return batch;
    }

    /**
     * Takes entries of one lane of a part into the batch, up to the given number. Guarded by this.
     *
     * @param bound the sum of the bounds of the batch, updated
     */
    private void take(int part,
                      int partBuckets,
                      Lane lane,
                      int maxEntries,
                      long maxBound,
                      boolean[] blocked,
                      List<QueueEntry> batch,
                      long[] bound)
    {
        for (int i = 0; i < partBuckets && batch.size() < maxEntries; i++)
        {
            if (blocked[i])
                continue;
            int bucket = part + ((nextBucket[part] + i) % partBuckets) * parts;
            ArrayDeque<QueueEntry> entries = queued[bucket] == null ? null : queued[bucket][lane.ordinal()];
            while (entries != null && !entries.isEmpty() && batch.size() < maxEntries)
            {
                long next = parseBound(entries.peekFirst());
                if (!batch.isEmpty() && bound[0] + next > maxBound)
                {
                    blocked[i] = true;
                    break;
                }
                batch.add(entries.pollFirst());
                bound[0] += next;
            }
        }
    }

    /**
     * The lanes in the order in which they are served: those of the memtables being flushed first; then the refresh
     * and the build lane that have taken less than their share of the indexer time served lately, the live lane, and
     * the lanes over their share, which therefore take more only when no live write waits. Guarded by this.
     */
    @VisibleForTesting
    Lane[] laneOrder()
    {
        boolean refreshFirst = isUnderShare(Served.REFRESH, pool.refreshShare());
        boolean buildFirst = isUnderShare(Served.BUILD, pool.buildShare());
        Lane[] order = new Lane[LANES.length];
        int next = 0;
        order[next++] = Lane.FLUSHING;
        order[next++] = Lane.FLUSHING_REFRESH;
        if (refreshFirst)
            order[next++] = Lane.REFRESH;
        if (buildFirst)
            order[next++] = Lane.BUILD;
        order[next++] = Lane.LIVE;
        if (!refreshFirst)
            order[next++] = Lane.REFRESH;
        if (!buildFirst)
            order[next] = Lane.BUILD;
        return order;
    }

    /** Guarded by this. */
    private boolean isUnderShare(Served served, int share)
    {
        long total = 0;
        for (long nanos : servedNanos)
            total += nanos;
        return share > 0 && servedNanos[served.ordinal()] * 100 <= share * total;
    }

    /**
     * Records the indexer time that a batch took, split among the kinds of its entries by their number, the time of
     * each base read going to the kind of its entry alone. The times are halved once they add up to more than
     * {@link #SHARE_WINDOW_NANOS}, so the shares follow the recent load, and those of the service times once they add
     * up to more than a third of {@code flush_wait_timeout}: one batch in hundreds takes as long as a hundred others,
     * as it writes out a segment, and it counts for them all. After {@link #SLOW_BATCHES} slow ones in a row the shard
     * is another one than the measure knows, and the measure starts again.
     *
     * @param entries the entries of the batch by {@link Served} kind
     * @param nanos the time of the batch, its base reads included
     * @param readNanos the time of the base reads by kind, part of {@code nanos}
     */
    @VisibleForTesting
    synchronized void served(long[] entries, long nanos, long[] readNanos)
    {
        long count = 0;
        long reads = 0;
        for (int i = 0; i < entries.length; i++)
        {
            count += entries[i];
            reads += readNanos[i];
        }
        if (count == 0)
            return;
        slowBatches = nanos > 2 * estimatedNanos(entries) ? slowBatches + 1 : 0;
        if (slowBatches == SLOW_BATCHES)
            restartMeasure();
        long rest = Math.max(0, nanos - reads);
        long total = 0;
        double window = pool.flushWaitNanos() / 3.0;
        for (int i = 0; i < servedNanos.length; i++)
        {
            if (entries[i] > 0)
            {
                long time = readNanos[i] + rest * entries[i] / count;
                servedNanos[i] += time;
                addMeasured(i, entries[i], time);
            }
            total += servedNanos[i];
        }
        boolean halveServed = total > SHARE_WINDOW_NANOS;
        for (int i = 0; i < servedNanos.length; i++)
        {
            if (halveServed)
                servedNanos[i] /= 2;
            // by itself: the work of a build does not shorten the measure of the live writes
            if (measuredNanos[i] > window)
            {
                measuredNanos[i] /= 2;
                measuredEntries[i] /= 2;
            }
        }
        updateDrain();
    }

    /** @return the time that a batch of these entries, by {@link Served} kind, is expected to take. Guarded by this. */
    private double estimatedNanos(long[] entries)
    {
        double nanos = 0;
        for (int i = 0; i < entries.length; i++)
            nanos += entries[i] * serviceNanos(i);
        return nanos;
    }

    /** Leaves in the measure one entry of each kind, at its estimate: the next batches decide. Guarded by this. */
    private void restartMeasure()
    {
        slowBatches = 0;
        for (int i = 0; i < measuredEntries.length; i++)
        {
            if (measuredEntries[i] > 1)
            {
                measuredNanos[i] /= measuredEntries[i];
                measuredEntries[i] = 1;
            }
        }
    }

    /**
     * Adds entries of one kind and their time to the measure of its service time, which is the mean. One batch makes it
     * at most twice as long, from the average of the node for the first one. This matters only while the measure is
     * short: neither the slow batches of a cold start nor a pause in them fill the queue by themselves. Guarded by
     * this.
     *
     * @param served the {@link Served} kind
     */
    private void addMeasured(int served, long entries, long nanos)
    {
        double estimate = serviceNanos(served);
        measuredEntries[served] += entries;
        measuredNanos[served] = Math.min(measuredNanos[served] + nanos, 2 * estimate * measuredEntries[served]);
    }

    /**
     * @return the estimate of the indexer time of an entry: the mean of those applied lately, or the average of the
     * node for a kind that is not measured. Guarded by this.
     */
    private double serviceNanos(int served)
    {
        return measuredEntries[served] >= 0.5 ? measuredNanos[served] / measuredEntries[served] : unmeasuredNanos;
    }

    /** After a change of the entries held or of their service time. Guarded by this. */
    private void updateDrain()
    {
        double nanos = 0;
        for (int i = 0; i < heldEntries.length; i++)
        {
            if (heldEntries[i] > 0)
                nanos += heldEntries[i] * serviceNanos(i);
        }
        drainNanos = (long) nanos;
    }

    /**
     * @return the bytes of heap that the parsed tree of the entry and its description can take, as the space of
     * parsing counts them
     */
    long parseBound(QueueEntry entry)
    {
        long text = entry.valueBytes();
        long tree = text == 0 ? 0 : ParseBounds.NODE.tree(text, limits.maxParsedValues);
        return tree + ParseBounds.NODE.description(text, limits.maxIndexedValues, limits.maxParsedValues, sortPaths)
               + builder.settings().analysisBound(text);
    }

    /**
     * Gives back a part taken by {@link #claim}, with the entries taken from it, which have been applied or dropped.
     */
    void release(int part, List<QueueEntry> batch)
    {
        release(part, batch, List.of());
    }

    /**
     * As {@link #release(int, List)}, but for the refresh entries that {@link #apply} did not start, which stay queued,
     * out of their lanes until {@link IndexerPool#readResumes} changes, or are dropped when the shard has failed, the
     * queue is closed, a truncate runs or their epoch got a gap since they were taken. The barriers of {@link #barrier}
     * wait for them, those of {@link #drained} do not (see {@link #park}).
     *
     * @param notStarted what {@link #apply} returned for the batch
     */
    void release(int part, List<QueueEntry> batch, List<QueueEntry> notStarted)
    {
        release(part, batch, notStarted, List.of());
    }

    /**
     * As {@link #release(int, List, List)}, but also for the refresh entries that {@link #readBase} left out of the
     * batch for its bound, which go back to their lanes at the place of their sequence, or are dropped as those.
     *
     * @param unread {@link BaseReads#unread} of the batch
     */
    void release(int part, List<QueueEntry> batch, List<QueueEntry> notStarted, List<QueueEntry> unread)
    {
        List<QueueEntry> left = batch;
        List<QueueEntry> dropped = new ArrayList<>();
        synchronized (this)
        {
            Preconditions.checkState(taken[part], "Part %s is not taken", part);
            taken[part] = false;
            takenEntries[part] = null;
            takenParts--;
            inFlight -= batch.size();
            if (!batch.isEmpty())
                lastMoveNanos = nanoTime();
            readsTried(batch, notStarted, unread);
            if ((!notStarted.isEmpty() || !unread.isEmpty()) && !failed && !closed && !truncating)
            {
                Set<QueueEntry> kept = Collections.newSetFromMap(new IdentityHashMap<>());
                kept.addAll(notStarted);
                kept.addAll(unread);
                left = new ArrayList<>(batch.size() - kept.size());
                for (QueueEntry entry : batch)
                {
                    if (!kept.contains(entry))
                        left.add(entry);
                }
                // a gap that came while they were taken drops them, or raises their epoch
                List<QueueEntry> parked = new ArrayList<>(notStarted.size());
                List<QueueEntry> gapped = new ArrayList<>();
                for (QueueEntry entry : notStarted)
                {
                    if (keptAfterGaps(entry, true))
                        parked.add(entry);
                    else
                        gapped.add(entry);
                }
                if (!parked.isEmpty())
                {
                    waitingReads.addAll(parked);
                    queuedCount += parked.size();
                    park(parked, dropped);
                }
                if (!notStarted.isEmpty())
                    hasRefusedReads = !waitingReads.isEmpty();
                // the row read for one of them was dropped: requests coalesce into it again, unless a gap drops it
                List<QueueEntry> requeued = new ArrayList<>(unread.size());
                for (QueueEntry entry : unread)
                {
                    if (keptAfterGaps(entry, true))
                        requeued.add(entry);
                    else
                        gapped.add(entry);
                }
                for (QueueEntry entry : requeued)
                    pendingRefreshes.putIfAbsent(entry.key(), entry);
                reinsert(requeued);
                queuedCount += requeued.size();
                forget(gapped);
                leave(gapped);
                dropped.addAll(gapped);
            }
            forget(left);
            leave(left);
        }
        for (QueueEntry entry : dropped)
            table.dropForGap(entry);
        failIfInconsistent();
    }

    /**
     * Refresh entries whose read was not started wait in {@link #waitingReads}: a flush does not wait for them, so the
     * shard gets a gap for each flushing epoch that one of them carries. They are no work for the shard until then.
     * Guarded by this.
     *
     * @param dropped receives the entries that a gap drops
     */
    private void park(List<QueueEntry> entries, List<QueueEntry> dropped)
    {
        for (QueueEntry entry : entries)
            removeEpoch(entry.epoch());
        removeHeld(entries);
        passEpochBarriers();
        for (Long epoch : new ArrayList<>(flushingEpochs))
        {
            for (QueueEntry entry : entries)
            {
                if (carries(entry, epoch))
                {
                    markGap(epoch, dropped);
                    break;
                }
            }
        }
    }

    /**
     * Gives back a part taken by {@link #claim}, with the entries taken from it, which were not applied: they go back
     * to the head of their lanes and stay queued, so the barriers behind them wait. On a shard that has failed since,
     * or a queue closed since, they are dropped, as for a truncate that runs, before which they were queued; so are
     * those of an epoch that has a gap since, as dropped entries.
     */
    void giveBack(int part, List<QueueEntry> batch)
    {
        List<QueueEntry> gapped = new ArrayList<>();
        synchronized (this)
        {
            Preconditions.checkState(taken[part], "Part %s is not taken", part);
            taken[part] = false;
            takenEntries[part] = null;
            takenParts--;
            inFlight -= batch.size();
            if (failed || closed || truncating)
            {
                forget(batch);
                leave(batch);
            }
            else
            {
                List<QueueEntry> kept = new ArrayList<>(batch.size());
                for (QueueEntry entry : batch)
                {
                    if (keptAfterGaps(entry, true))
                        kept.add(entry);
                    else
                        gapped.add(entry);
                }
                reinsert(kept);
                queuedCount += kept.size();
                forget(gapped);
                leave(gapped);
            }
        }
        for (QueueEntry entry : gapped)
            table.dropForGap(entry);
        failIfInconsistent();
    }

    /**
     * Puts entries back in their lanes, at the place of their sequence. Guarded by this.
     */
    private void reinsert(List<QueueEntry> batch)
    {
        // by bucket then lane; each group sorted by sequence, as a flush can move some entries to another lane
        List<List<QueueEntry>> groups = new ArrayList<>(Collections.nCopies(buckets * LANES.length, null));
        for (QueueEntry entry : batch)
        {
            entry.lane = laneOf(entry, entry.lane);
            int group = bucketOf(entry) * LANES.length + entry.lane.ordinal();
            if (groups.get(group) == null)
                groups.set(group, new ArrayList<>());
            groups.get(group).add(entry);
        }
        for (int group = 0; group < groups.size(); group++)
        {
            List<QueueEntry> entries = groups.get(group);
            if (entries == null)
                continue;
            entries.sort((x, y) -> Long.compare(x.sequence, y.sequence));
            insert(group / LANES.length, LANES[group % LANES.length], entries);
        }
    }

    /**
     * An entry of the epoch leaves {@link #pendingEpochs}. One that it does not count is recorded, and the shard fails
     * at {@link #failIfInconsistent}, after the lock: the caller completes what it does. Guarded by this.
     */
    private void removeEpoch(long epoch)
    {
        if (!pendingEpochs.remove(epoch) && inconsistency == null)
            inconsistency = new IllegalStateException("An entry of epoch " + epoch + " left the queue of the shard " +
                                                      shard + " uncounted");
    }

    /**
     * Fails the shard when {@link #removeEpoch} found an inconsistency: the barriers of its epochs could pass too early
     * or never.
     */
    private void failIfInconsistent()
    {
        IllegalStateException cause = inconsistency;
        if (cause != null)
            fail(cause);
    }

    /**
     * The entries have left the queue: their charges are given back before a barrier that waits for them passes, so
     * that a caller of {@link #barrier} finds them given back. Guarded by this.
     */
    private void leave(List<QueueEntry> entries)
    {
        for (QueueEntry entry : entries)
            removeEpoch(entry.epoch());
        // before the charges are given back, which wakes the writes of the commit log replay that wait for both
        removeHeld(entries);
        passEpochBarriers();
        leaveParked(entries);
    }

    /** Guarded by this. */
    private void removeHeld(List<QueueEntry> entries)
    {
        for (QueueEntry entry : entries)
            heldEntries[servedOf(entry).ordinal()]--;
        updateDrain();
    }

    /**
     * As {@link #leave}, for entries of {@link #waitingReads}, which {@link #pendingEpochs} and {@link #heldEntries}
     * no longer count. Guarded by this.
     */
    private void leaveParked(List<QueueEntry> entries)
    {
        uncharge(entries);
        passBarriers(entries);
    }

    /** Guarded by this. */
    private void passEpochBarriers()
    {
        if (epochBarriers.isEmpty())
            return;
        Iterator<Barrier> waiting = epochBarriers.iterator();
        while (waiting.hasNext())
        {
            Barrier barrier = waiting.next();
            if (!pendingEpochs.anyUpTo(barrier.sequence))
            {
                waiting.remove();
                barrier.passed.decrement();
            }
        }
    }

    /**
     * The entries, which {@link #pendingEpochs} does not count, have left the queue. Guarded by this.
     */
    private void passBarriers(List<QueueEntry> entries)
    {
        if (barriers.isEmpty())
            return;
        Iterator<Barrier> waiting = barriers.iterator();
        while (waiting.hasNext())
        {
            Barrier barrier = waiting.next();
            for (QueueEntry entry : entries)
            {
                if (entry.sequence <= barrier.sequence)
                    barrier.remaining--;
            }
            if (barrier.remaining == 0)
            {
                waiting.remove();
                barrier.passed.decrement();
            }
        }
    }

    /**
     * Gives back what the entries are charged to, once for each share, and clears their charges.
     */
    private static void uncharge(List<QueueEntry> entries)
    {
        QueueSpace.Share share = null;
        long bytes = 0;
        for (QueueEntry entry : entries)
        {
            if (entry.charge == null)
                continue;
            if (entry.charge != share)
            {
                if (share != null)
                    share.release(bytes);
                share = entry.charge;
                bytes = 0;
            }
            bytes += entry.bytes();
            // no later path can give it back again
            entry.charge = null;
        }
        if (share != null)
            share.release(bytes);
    }

    /**
     * Applies the entries taken in one batch to the shard. A write entry is compared with the stored document of its
     * key under the rules of the base table ({@link VersionRules}): its document takes the place of the stored one,
     * or nothing changes, or a placeholder takes its place and the row is read again. A refresh entry replaces the
     * document with the row of its key that {@link #readBase} read (see {@link #refresh}); one whose read was not
     * started is left out. A placeholder keeps the vector fields of the document it replaces.
     * <p>
     * The key is looked up first in the entries of the batch, then in the version map, then in the reader. Only the
     * last change of a key in the batch reaches the engine, as an addition when the lookup found no document.
     * <p>
     * A document that cannot be made, or that the engine rejects, is replaced by a rejected document, with the stamp
     * that the document had and without the content, which every query rechecks against the row; such a document is
     * counted and logged. A placeholder or a rejected document that the engine rejects too fails the shard, rather
     * than leave the key with the document it had.
     * <p>
     * When the version map of the shard takes more than its share of the heap, the shard is refreshed.
     *
     * @param reads the base reads of the refresh entries of the batch, done by {@link #readBase} before the permit of
     * the batch was taken
     * @return the refresh entries that were not started, for {@link #release(int, List, List)}
     * @throws IllegalStateException when a placeholder or a rejected document is rejected
     */
    List<QueueEntry> apply(List<QueueEntry> batch, BaseReads reads) throws IOException
    {
        long start = nanoTime();
        long[] entries = new long[Served.values().length];
        Map<DocumentKey, Change> changes = new LinkedHashMap<>();
        List<QueueEntry> refreshes = new ArrayList<>();
        long written = 0;
        boolean hasWrite = false;
        long nowInSeconds = FBUtilities.nowInSeconds();
        long gcBefore = table.rows().gcBefore(nowInSeconds);
        Predicate<DocumentVersion> mayBePurged = version -> VersionRules.mayBePurged(version, nowInSeconds, gcBefore);
        LongPredicate hasEnded = table.epochs()::hasEnded;
        boolean isReplay = pool.isCommitLogReplay();
        VectorBatch vectorBatch = new VectorBatch(vectors);
        try (Lookup lookup = new Lookup())
        {
            for (QueueEntry entry : batch)
            {
                Read read = reads.reads.get(entry);
                if (entry.kind() == QueueEntry.Kind.REFRESH && read == null)
                    continue;
                entries[servedOf(entry).ordinal()]++;
                hasWrite |= standsForWrite(entry);
                written += entry.key().getKey().remaining() + (read != null && read.row != null
                                                               ? read.row.valueBytes()
                                                               : entry.valueBytes());
                DocumentKey key = keyOf(entry);
                Change previous = changes.get(key);
                VersionMap.Entry stored = previous == null ? lookup.find(key) : previous.stored();
                if (previous == null)
                    vectorBatch.found(key, stored);
                boolean isStored = previous == null ? stored != null : previous.isStored;
                if (read != null)
                {
                    Change change = refresh(entry, read, key, stored, isStored, mayBePurged, vectorBatch);
                    // a key without a document before the batch needs no removal
                    if (change.entry.isRemoved() && !isStored)
                        changes.remove(key);
                    else
                        changes.put(key, change);
                    continue;
                }
                DocumentVersion version = VersionRules.versionOf(entry);
                VersionRules.Outcome outcome = VersionRules.decide(version, entry.epoch(), entry.rewrites(), stored,
                                                                    hasEnded, mayBePurged);
                // the table does not have every row yet during the replay of the commit log
                if (outcome.needsRefresh() && !(isReplay && stored.isPlaceholder()))
                    refreshes.add(entry);
                if (outcome == VersionRules.Outcome.PLACEHOLDER)
                    changes.put(key, placeholder(entry, key, stored, isStored));
                else if (outcome == VersionRules.Outcome.WRITE || outcome == VersionRules.Outcome.WRITE_AGAIN)
                    changes.put(key, document(entry, key, new DocumentStamp(version, entry.epoch(),
                                                                            outcome == VersionRules.Outcome.WRITE_AGAIN
                                                                            && stored.isLate()),
                                              stored, isStored, vectorBatch));
                else if (outcome == VersionRules.Outcome.REWRITE)
                    changes.put(key, document(entry, key, new DocumentStamp(version, stored.epoch(), stored.isLate()),
                                              stored, isStored, vectorBatch));
            }
        }

        if (!changes.isEmpty())
        {
            applyChanges(changes, vectorBatch);
            pendingBytes.addAndGet(written);
            appliedChanges.incrementAndGet();
        }
        // before the entries leave the queue, and so no longer hold the watermark
        if (hasWrite)
            appliedWrites.incrementAndGet();
        long now = nanoTime();
        for (QueueEntry entry : batch)
        {
            if (servedOf(entry) == Served.LIVE)
                table.metrics().queueDelay.update(now - entry.enqueuedNanos, TimeUnit.NANOSECONDS);
        }
        // no flush waits for these: they belong to no write, and the placeholder stored until then hides no row
        for (QueueEntry entry : refreshes)
            table.enqueueRefresh(entry.key(), 0);
        refreshIfOver(pool.versionMapShare());
        long end = nanoTime();
        served(entries, end - start + reads.totalNanos() + takeWaitedForVectors(), reads.nanos);
        return reads.notStarted;
    }

    /**
     * As {@link #apply(List, BaseReads)}, with the base reads done first.
     */
    @VisibleForTesting
    List<QueueEntry> apply(List<QueueEntry> batch) throws IOException
    {
        return apply(batch, readBase(batch, Long.MAX_VALUE));
    }

    /**
     * Reads the base rows of the refresh entries of a batch, which the caller then applies. Done before the permit of
     * the batch is taken, so that the bound of each document read counts in it; nothing taken after the batch can be
     * missing from a read, as every entry of the key applied before it was queued after its put. A read that would
     * open an sstable of a stalled data directory, or of a directory that holds all the indexer threads but one, is
     * not started: its entry is in {@link BaseReads#notStarted}.
     * <p>
     * The batch is cut to the bound that {@link #take} kept, now with the rows read: once the bounds of the entries
     * counted so far and of a row read would pass it, that row is dropped and no other is read, unless nothing is
     * counted yet. The refresh entries left out are in {@link BaseReads#unread}, for {@link #release} to queue them
     * again; {@link BaseReads#bound} is that of what is applied.
     *
     * @param maxBound the bound of the heap of the parse of the batch
     * @throws VirtualMachineError other than an {@link InternalError}, that a read throws
     */
    BaseReads readBase(List<QueueEntry> batch, long maxBound)
    {
        BaseReads reads = new BaseReads();
        int counted = 0;
        for (QueueEntry entry : batch)
        {
            if (entry.kind() != QueueEntry.Kind.REFRESH)
            {
                reads.bound += parseBound(entry);
                counted++;
            }
        }
        for (QueueEntry entry : batch)
        {
            if (entry.kind() != QueueEntry.Kind.REFRESH)
                continue;
            if (!reads.unread.isEmpty())
            {
                reads.unread.add(entry);
                continue;
            }
            long start = nanoTime();
            Read read = read(entry);
            if (read == null)
            {
                reads.notStarted.add(entry);
                continue;
            }
            reads.nanos[servedOf(entry).ordinal()] += nanoTime() - start;
            long bound = parseBound(read.row == null ? entry : read.row);
            if (counted > 0 && reads.bound + bound > maxBound)
            {
                reads.unread.add(entry);
                continue;
            }
            reads.reads.put(entry, read);
            reads.bound += bound;
            counted++;
        }
        return reads;
    }

    /**
     * @return the read of the row of the key of a refresh entry, null when it is not started
     */
    @Nullable
    private Read read(QueueEntry entry)
    {
        BaseRows rows = table.rows();
        long since = pool.readResumes();
        Set<Path> directories;
        try
        {
            directories = rows.directoriesOf(entry.key());
        }
        catch (Throwable t)
        {
            return failedRead(entry, t, null);
        }
        if (!pool.startRead(directories, dataDirectory))
        {
            entry.notStartedAt = since;
            return null;
        }
        startRead(entry);
        boolean succeeded = false;
        try
        {
            QueueEntry row = rows.read(entry.key());
            succeeded = true;
            return new Read(row, null);
        }
        catch (Throwable t)
        {
            return failedRead(entry, t, directories);
        }
        finally
        {
            pool.endRead(directories, dataDirectory, succeeded);
        }
    }

    /**
     * A read that failed: counted, logged and handed to the {@link JVMStabilityInspector}, as an error of the disk of
     * the sstables read when the JVM reports one in a mapped file as an {@link InternalError} and the read opened
     * sstables of one directory only. Any other {@link VirtualMachineError} is thrown.
     */
    private Read failedRead(QueueEntry entry, Throwable error, @Nullable Set<Path> directories)
    {
        if (error instanceof VirtualMachineError && !(error instanceof InternalError))
            throw (VirtualMachineError) error;
        startRead(entry);
        failedReads.increment();
        noSpamLogger.warn("The base row of a key of the shard {} could not be read; its document is a placeholder " +
                          "without a version until it is read again: {}", shard, error);
        JVMStabilityInspector.inspectThrowable(inspected(error, directories));
        return new Read(null, error);
    }

    /**
     * @param directories the data directories of the sstables that the read opened, null when they are not known
     * @return what the {@link JVMStabilityInspector} gets of an error of a read: an {@link InternalError} as an error
     * of the disk when the read opened sstables of one directory only, as the disk is not known otherwise
     */
    @VisibleForTesting
    static Throwable inspected(Throwable error, @Nullable Set<Path> directories)
    {
        if (error instanceof InternalError && directories != null && directories.size() == 1)
            return new FSReadError(error, directories.iterator().next());
        return error;
    }

    /**
     * The change of a refresh entry: the document of the version that the base table keeps, stamped with the epoch of
     * its source, which replaces the stored one whatever its version; nothing for a key the table has nothing of; a
     * placeholder without a version when the read failed, or when the version read may be purged: a compaction that
     * started before older rows came to the table, as from an import, does not see them, and purges the deletion that
     * the read found, which shows these rows without another write.
     */
    private Change refresh(QueueEntry entry,
                           Read read,
                           DocumentKey key,
                           @Nullable VersionMap.Entry stored,
                           boolean isStored,
                           Predicate<DocumentVersion> mayBePurged,
                           VectorBatch vectorBatch)
    {
        if (read.failure != null)
            return placeholder(entry, key, stored, isStored);
        if (read.row != null)
        {
            DocumentVersion version = VersionRules.versionOf(read.row);
            return mayBePurged.test(version) ? placeholder(entry, key, stored, isStored)
                                             : document(read.row, key,
                                                        new DocumentStamp(version, read.row.epoch(), false), stored,
                                                        isStored, vectorBatch);
        }
        return new Change(key, null, isStored, VersionMap.Entry.REMOVED, DocumentUpdate.remove(key));
    }

    /** @return the kind of indexer time that an entry takes: by its lane in the build lane, else by its kind */
    private static Served servedOf(QueueEntry entry)
    {
        if (entry.lane == Lane.BUILD)
            return Served.BUILD;
        return entry.kind() == QueueEntry.Kind.REFRESH ? Served.REFRESH : Served.LIVE;
    }

    /**
     * @return whether the entry stands for a write of a client, which holds the visibility watermark until it is
     * visible, see {@link #visibleBefore()}: any entry but those of a build, and the refresh entries without an epoch,
     * until whose read the document stored hides no row. None that does is in the build lane.
     */
    private static boolean standsForWrite(QueueEntry entry)
    {
        return entry.epoch() != 0 || servedOf(entry) == Served.LIVE;
    }

    /**
     * The base reads of the refresh entries of a batch.
     */
    static final class BaseReads
    {
        /** By refresh entry, the read of each one applied. */
        private final Map<QueueEntry, Read> reads = new IdentityHashMap<>();
        /** The refresh entries whose read was not started. */
        final List<QueueEntry> notStarted = new ArrayList<>();
        /** The refresh entries left out of the batch for its bound, queued again in their lanes. */
        final List<QueueEntry> unread = new ArrayList<>();
        /** The bound of the heap of the parse of what is applied: the entries of the batch, and the rows read. */
        long bound;
        /** The time of the reads, by {@link Served} kind. */
        private final long[] nanos = new long[Served.values().length];

        private long totalNanos()
        {
            long total = 0;
            for (long read : nanos)
                total += read;
            return total;
        }
    }

    /** A base read: the row, null when the table has nothing of the key or the read failed. */
    private static final class Read
    {
        @Nullable
        final QueueEntry row;
        @Nullable
        final Throwable failure;

        Read(@Nullable QueueEntry row, @Nullable Throwable failure)
        {
            this.row = row;
            this.failure = failure;
        }
    }

    private void applyChanges(Map<DocumentKey, Change> changes, VectorBatch vectorBatch) throws IOException
    {
        vectorBatch.beforeApply(changes);
        List<DocumentUpdate> updates = new ArrayList<>(changes.size());
        Map<DocumentUpdate, Change> byUpdate = new IdentityHashMap<>();
        for (Change change : changes.values())
        {
            updates.add(change.update);
            byUpdate.put(change.update, change);
        }
        AppliedBatch applied = shard.engine().apply(updates);
        if (!applied.rejections().isEmpty())
        {
            List<DocumentUpdate> replacements = new ArrayList<>(applied.rejections().size());
            for (AppliedBatch.Rejection rejection : applied.rejections())
            {
                Change change = byUpdate.get(rejection.update());
                if (change.stamp == null)
                    throw new IllegalStateException("The placeholder of " + change.key + " was rejected",
                                                    rejection.cause());
                rejectedDocuments.increment();
                noSpamLogger.warn("The shard {} rejected a document, which is recorded in its place for every query " +
                                  "to check against its row: {}", shard, rejection.cause());
                Change rejected = change.rejected(builder.rejected(change.key, change.stamp));
                changes.put(change.key, rejected);
                replacements.add(rejected.update);
            }
            AppliedBatch replaced = shard.engine().apply(replacements);
            if (!replaced.rejections().isEmpty())
            {
                AppliedBatch.Rejection rejection = replaced.rejections().get(0);
                throw new IllegalStateException("The rejected document of " + rejection.update().key() +
                                                " was rejected", rejection.cause());
            }
        }
        vectorBatch.applied(changes);
        // once applied, so that the refresh that forgets an entry shows its document
        for (Change change : changes.values())
            versions.put(change.key, change.entry);
    }

    /**
     * What the documents of a batch add to the vector stores, and name of them. Nothing for a table without a vector
     * index.
     */
    private static final class VectorBatch
    {
        private final List<ShardVectors> indexes;
        private final List<ShardVectors.Batch> batches;
        /** What the document of each key names before the batch. */
        private final Map<DocumentKey, PathIndexValues> before = new HashMap<>();

        VectorBatch(List<ShardVectors> indexes)
        {
            this.indexes = indexes;
            this.batches = new ArrayList<>(indexes.size());
            for (ShardVectors index : indexes)
                batches.add(index.new Batch());
        }

        void found(DocumentKey key, @Nullable VersionMap.Entry stored)
        {
            if (!indexes.isEmpty())
                before.put(key, stored == null ? PathIndexValues.NONE : stored.vectors());
        }

        /**
         * @param stored the document that the one to make replaces
         * @return {@code null} without a vector index
         */
        @Nullable
        PathIndexer indexer(@Nullable VersionMap.Entry stored)
        {
            if (indexes.isEmpty())
                return null;
            return (key, document) -> {
                PathIndexValues.Builder values = PathIndexValues.builder();
                for (ShardVectors.Batch batch : batches)
                    batch.addVector(key, stored == null ? null : stored.vectors(), document, values);
                return values.build();
            };
        }

        void beforeApply(Map<DocumentKey, Change> changes) throws IOException
        {
            if (indexes.isEmpty())
                return;
            Map<DocumentKey, PathIndexValues> after = named(changes);
            for (ShardVectors.Batch batch : batches)
                batch.beforeApply(before, after);
        }

        void applied(Map<DocumentKey, Change> changes)
        {
            if (indexes.isEmpty())
                return;
            Map<DocumentKey, PathIndexValues> after = named(changes);
            for (ShardVectors.Batch batch : batches)
                batch.applied(after);
        }

        private static Map<DocumentKey, PathIndexValues> named(Map<DocumentKey, Change> changes)
        {
            Map<DocumentKey, PathIndexValues> named = new HashMap<>();
            for (Map.Entry<DocumentKey, Change> change : changes.entrySet())
                named.put(change.getKey(), change.getValue().entry.vectors());
            return named;
        }
    }

    private Change document(QueueEntry entry, DocumentKey key, DocumentStamp stamp, @Nullable VersionMap.Entry stored,
                            boolean isStored, VectorBatch vectorBatch)
    {
        DocumentDescription document = entry.isDeletion() ? builder.tombstone(key, stamp)
                                                          : describe(entry, key, stamp, vectorBatch.indexer(stored));
        return new Change(key, stamp, isStored, document, isStored ? DocumentUpdate.replace(document)
                                                                    : DocumentUpdate.add(document));
    }

    /**
     * @return the document of a write, or a rejected document when it cannot be made: one row does not fail the shard
     */
    private DocumentDescription describe(QueueEntry entry, DocumentKey key, DocumentStamp stamp,
                                         @Nullable PathIndexer vectorIndexer)
    {
        try
        {
            boolean mustRecheck = VersionRules.hasInvalidDeletionTime(entry);
            return vectorIndexer == null ? builder.document(key, stamp, entry.value(), mustRecheck)
                                         : builder.documentWithVectors(key, stamp, entry.value(), mustRecheck, vectorIndexer);
        }
        catch (RuntimeException | StackOverflowError e)
        {
            rejectedDocuments.increment();
            // the message may have a value of the document
            noSpamLogger.error("The document of {} could not be made for the shard {}; it is recorded as rejected, " +
                               "for every query to check against its row: {}", key, shard, e.getClass().getName());
            logger.debug("A document could not be made", e);
            return builder.rejected(key, stamp);
        }
    }

    /**
     * @param stored the document that the placeholder replaces, null when none
     */
    private Change placeholder(QueueEntry entry, DocumentKey key, @Nullable VersionMap.Entry stored, boolean isStored)
    {
        PathIndexValues vectors = stored == null ? builder.withoutVectors() : stored.vectors();
        if (vectors == null)
        {
            // the vector fields are those of the view of the last refresh, which the engine copies
            DocumentDescription placeholder = builder.placeholder(key, null, false, PathIndexValues.NONE);
            return new Change(key, null, isStored, new VersionMap.Entry(null, 0, true, false, null),
                              DocumentUpdate.replaceKeepingVectors(placeholder));
        }
        DocumentDescription placeholder = builder.placeholder(key, null, false, vectors);
        return new Change(key, null, isStored, placeholder, isStored ? DocumentUpdate.replace(placeholder)
                                                                      : DocumentUpdate.add(placeholder));
    }

    private static DocumentKey keyOf(QueueEntry entry)
    {
        return DocumentBuilder.key(entry.key().getKey(), entry.key().getToken().getLongValue());
    }

    /**
     * Refreshes the shard: what was applied before is visible to the readers and in the views acquired afterwards, and
     * the version map forgets it. One refresh at a time: a caller waits for the one that runs. Thread-safe.
     * <p>
     * A shard behind a queue is refreshed only through its queue: a refresh of its engine alone is safe, but leaves the
     * version map holding keys that the reader shows already, and is in no view.
     * <p>
     * It counts as work in the data directory of the shard, which stalls when nothing progresses there meanwhile.
     *
     * @return as {@link org.apache.cassandra.index.json.engine.ShardEngine#refresh}
     */
    public boolean refresh() throws IOException
    {
        IndexerPool.DirectoryWork work = pool.workStarted(dataDirectory);
        boolean written = false;
        try
        {
            synchronized (refreshLock)
            {
                written = refreshLocked();
            }
            return written;
        }
        finally
        {
            work.ended(written);
        }
    }

    /**
     * Asks for the merges of the shard, as {@link org.apache.cassandra.index.json.engine.ShardEngine#maybeMerge}. It
     * counts as work in the data directory of the shard, as {@link #refresh} does.
     */
    public void maybeMerge() throws IOException
    {
        IndexerPool.DirectoryWork work = pool.workStarted(dataDirectory);
        try
        {
            shard.engine().maybeMerge();
        }
        finally
        {
            work.ended(false);
        }
    }

    /**
     * Refreshes the shard when the keys of its version map put since the last refresh take at least these bytes, after
     * the refresh that runs, if any.
     */
    @VisibleForTesting
    void refreshIfOver(long bytes) throws IOException
    {
        if (unrefreshedBytes() < bytes)
            return;
        synchronized (refreshLock)
        {
            if (unrefreshedBytes() >= bytes)
                refreshLocked();
        }
    }

    /** @return the heap of the keys put since the last refresh, in the version map and for the vector stores */
    private long unrefreshedBytes()
    {
        long bytes = versions.currentBytes();
        for (ShardVectors index : vectors)
            bytes += index.bytes();
        return bytes;
    }

    /**
     * Deletes the documents of the shard with these tokens, which the next view shows, and with them their vectors. No
     * entry with one of the tokens is queued or applied meanwhile.
     */
    void deleteTokens(TokenIntervals deleted) throws IOException
    {
        // the vector store has those of the other shards of the directory too
        TokenIntervals tokens = TokenIntervals.intersection(deleted, ShardSlices.tokens(slice()));
        synchronized (refreshLock)
        {
            engine.deleteTokens(tokens);
            appliedChanges.incrementAndGet();
            versions.delete(tokens);
            for (ShardVectors index : vectors)
                index.deleted(tokens);
        }
    }

    private void syncVectors() throws IOException
    {
        for (ShardVectors index : vectors)
            index.store().sync();
    }

    /**
     * Commits the shard as {@link IndexShard#commit}, unless no batch changed it since the last commit made here. One
     * commit at a time.
     *
     * @return whether it committed
     */
    public boolean commit(long bootCounter, long journalSequence) throws IOException
    {
        synchronized (commitLock)
        {
            // read before the commit begins: the commit holds every change counted so far
            long changes = appliedChanges.get();
            if (changes == committedChanges)
                return false;
            long start = nanoTime();
            try
            {
                shard.commit(bootCounter, journalSequence);
            }
            finally
            {
                table.metrics().shardCommitTime.update(nanoTime() - start, TimeUnit.NANOSECONDS);
            }
            committedChanges = changes;
            return true;
        }
    }

    /** @return the batches that changed the shard so far */
    public long appliedChanges()
    {
        return appliedChanges.get();
    }

    /** @return the batches whose changes the last commit made by {@link #commit} holds */
    public long committedChanges()
    {
        return committedChanges;
    }

    /** Guarded by {@link #refreshLock}. */
    private boolean refreshLocked() throws IOException
    {
        // read before the refresh starts: what these count was applied before it, so it is visible after it
        long applied = appliedChanges.get();
        long writes = appliedWrites.get();
        long oldest = oldestWriteNanos();
        long pending = pendingBytes.get();
        versions.beforeRefresh();
        for (ShardVectors index : vectors)
            index.beforeRefresh();
        boolean changed = shard.engine().refresh();
        // also when nothing changed: the view of the refresh before can have failed
        publish();
        // from here on, as the views show the keys: what a read waits for is visible, and the map forgets
        versions.afterRefresh();
        pendingBytes.addAndGet(-pending);
        appliedAtRefresh = applied;
        writesAtRefresh = writes;
        visibleBefore.accumulateAndGet(oldest, ShardQueue::later);
        return changed;
    }

    /** Publishes the refresh, with the vectors that it makes live. Guarded by {@link #refreshLock}. */
    private void publish() throws IOException
    {
        if (vectors.isEmpty())
        {
            views.refreshed(shard);
            return;
        }
        Map<VectorStore, VectorStore.Update> updates = new HashMap<>();
        // that of the view: no other refresh runs
        try (ShardReader reader = shard.engine().acquireReader())
        {
            for (ShardVectors index : vectors)
                updates.put(index.store(), index.changesOf(reader));
        }
        boolean isShown = views.refreshed(shard, updates);
        for (ShardVectors index : vectors)
        {
            if (!isShown)
                index.refreshNotShown();
            index.afterRefresh();
        }
    }

    /**
     * @return the bytes of the keys and values that the batches which changed the shard applied since the last
     * refresh, as far as their entries tell: the bytes of the documents that a refresh would make visible
     */
    public long pendingBytes()
    {
        return pendingBytes.get();
    }

    /**
     * @param bufferShare the share of {@code indexing_buffer_space} of the shard, read by the caller
     * @return whether the shard is to be refreshed for its memory: the keys put in its version map since the last
     * refresh take their share of the heap, or the changes not written to a segment a quarter of the buffer share,
     * as the engine writes segments itself from half of it on. Never waits for the engine.
     */
    public boolean isOverMemoryShare(long bufferShare)
    {
        return unrefreshedBytes() >= pool.versionMapShare()
               || shard.engine().statistics().bufferedBytes() >= bufferShare / 4;
    }

    /**
     * @return the visibility watermark of the shard, in the time of {@code Clock.Global.nanoTime()}: every entry
     * queued before it that stands for a write was applied before the last refresh, so a reader acquired since shows
     * it, or was dropped. What a build queues does not hold it, and nothing tells when a reader shows that. It never
     * goes back. A dropped entry leaves its shard failed or with a gap, which the watermark does not tell.
     */
    public long visibleBefore()
    {
        return visibleBefore.get();
    }

    /**
     * Moves the watermark of a shard that has applied no write since the last refresh, or nothing that changed it, to
     * the oldest write queued, or to now when there is none, without a refresh: the writes applied before are visible
     * already. Never waits for the engine.
     */
    public void advanceIdleWatermark()
    {
        // without the lock of the queue when a write is not visible
        if (!showsAppliedWrites())
            return;
        long oldest = oldestWriteNanos();
        // read again after: a batch applied before the oldest write was read is counted
        if (showsAppliedWrites())
            visibleBefore.accumulateAndGet(oldest, ShardQueue::later);
    }

    private boolean showsAppliedWrites()
    {
        return appliedWrites.get() == writesAtRefresh || appliedChanges.get() == appliedAtRefresh;
    }

    /**
     * @return whether a refresh that starts now shows every write queued until this time, in the time of
     * {@code Clock.Global.nanoTime()}: none is left to apply
     */
    boolean hasAppliedUntil(long nanos)
    {
        return oldestWriteNanos() - nanos > 0;
    }

    /** Of two times of {@code Clock.Global.nanoTime()}, whose difference alone tells their order. */
    private static long earlier(long first, long second)
    {
        return second - first < 0 ? second : first;
    }

    private static long later(long first, long second)
    {
        return second - first > 0 ? second : first;
    }

    /**
     * @return the enqueue time of the oldest entry that stands for a write (see {@link #standsForWrite}), queued,
     * taken or waiting for its read, now when there is none
     */
    private synchronized long oldestWriteNanos()
    {
        long oldest = nanoTime();
        for (ArrayDeque<QueueEntry>[] lanes : queued)
        {
            if (lanes == null)
                continue;
            for (Lane lane : LANES)
            {
                ArrayDeque<QueueEntry> entries = lanes[lane.ordinal()];
                // the build lane can be long, and has none
                if (entries == null || lane == Lane.BUILD)
                    continue;
                for (QueueEntry entry : entries)
                {
                    if (standsForWrite(entry))
                    {
                        oldest = earlier(oldest, entry.enqueuedNanos);
                        break;
                    }
                }
            }
        }
        for (List<QueueEntry> batch : takenEntries)
        {
            if (batch != null)
                oldest = oldestWriteNanos(batch, oldest);
        }
        return oldestWriteNanos(waitingReads, oldest);
    }

    private static long oldestWriteNanos(Collection<QueueEntry> entries, long oldest)
    {
        for (QueueEntry entry : entries)
        {
            if (standsForWrite(entry))
                oldest = earlier(oldest, entry.enqueuedNanos);
        }
        return oldest;
    }

    /**
     * @return whether the key was written since the last refresh of the shard, which its readers may not show
     */
    public boolean isWrittenSinceRefresh(Bytes key, long token)
    {
        // keys are equal whatever their terms
        return versions.get(DocumentKey.of(key, key, token)) != null;
    }

    @VisibleForTesting
    VersionMap versions()
    {
        return versions;
    }

    /**
     * What a batch changes for a key.
     */
    private static final class Change
    {
        final DocumentKey key;
        /** Of the document, null for a placeholder. */
        @Nullable
        final DocumentStamp stamp;
        /** Whether the key had a document before the batch. */
        final boolean isStored;
        final VersionMap.Entry entry;
        final DocumentUpdate update;

        Change(DocumentKey key, @Nullable DocumentStamp stamp, boolean isStored, VersionMap.Entry entry,
               DocumentUpdate update)
        {
            this.key = key;
            this.stamp = stamp;
            this.isStored = isStored;
            this.entry = entry;
            this.update = update;
        }

        Change(DocumentKey key, @Nullable DocumentStamp stamp, boolean isStored, DocumentDescription document,
               DocumentUpdate update)
        {
            this(key, stamp, isStored, entryOf(stamp, document), update);
        }

        /** @return the entry that a later entry of the key in the batch finds, null when the key has no document */
        @Nullable
        VersionMap.Entry stored()
        {
            return entry.isRemoved() ? null : entry;
        }

        private static VersionMap.Entry entryOf(@Nullable DocumentStamp stamp, DocumentDescription document)
        {
            PathIndexValues vectors = PathIndexValues.vectorsOf(document);
            return stamp == null ? new VersionMap.Entry(null, 0, true, false, vectors)
                                 : new VersionMap.Entry(stamp.version(), stamp.epoch(), false, stamp.isLate(), vectors);
        }

        /** @return the change that writes a rejected document in the place of this one */
        Change rejected(DocumentDescription document)
        {
            return new Change(key, stamp, isStored, document, isStored ? DocumentUpdate.replace(document)
                                                                        : DocumentUpdate.add(document));
        }
    }

    /**
     * Finds the stored document of a key in the version map, then in a reader acquired after the last refresh that
     * made the map forget keys.
     */
    private final class Lookup implements AutoCloseable
    {
        @Nullable
        private ShardReader reader;
        /** {@link VersionMap#refreshes} when the reader was acquired. */
        private long refreshes;

        @Nullable
        VersionMap.Entry find(DocumentKey key) throws IOException
        {
            VersionMap.Entry entry = versions.get(key);
            if (entry != null)
                return entry.isRemoved() ? null : entry;
            long current = versions.refreshes();
            if (reader == null || current != refreshes)
            {
                close();
                refreshes = current;
                reader = shard.engine().acquireReader();
            }
            StoredDocument document = reader.lookup(key);
            if (document == null)
                return null;
            if (vectors.isEmpty())
                return VersionMap.Entry.of(document);
            PathIndexValues.Builder named = PathIndexValues.builder();
            for (ShardVectors index : vectors)
                index.addNamed(document, named);
            return VersionMap.Entry.of(document, named.build());
        }

        @Override
        public void close() throws IOException
        {
            if (reader != null)
            {
                reader.close();
                reader = null;
            }
        }
    }

    /**
     * Measures the shard: its size, which decides its division, and its segments, merge backlog and reader state.
     * Called by a thread that applied entries, and by the pool at each tick; never waits. When the engine cannot tell,
     * the last measure stays and the failure is counted: the shard has not failed for that. A vector store without
     * progress fails here.
     */
    void measure()
    {
        for (ShardVectors index : vectors)
            index.store().failIfStalled(nanoTime());
        measuredWaitNanos = liveWaitNanos();
        long before = truncates;
        try
        {
            ShardStatistics current = shard.engine().statistics();
            synchronized (this)
            {
                if (truncates != before)
                    return;
                diskBytes = current.diskBytes();
                statistics = current;
            }
        }
        catch (RuntimeException e)
        {
            failedMeasures.increment();
            noSpamLogger.warn("The size of the shard {} could not be measured; the last one stays: {}", shard, e);
        }
    }

    /** @return the documents that could not be made or that the engine rejected, each one a rejected document */
    public long rejectedDocuments()
    {
        return rejectedDocuments.sum();
    }

    /**
     * @param unmeasuredNanos the service time of an entry of a kind that the shard has not measured lately, from now on
     * @return the indexer time that one thread needs to apply what the shard holds, from the service time measured for
     * each kind of entry over the last seconds of indexer time
     */
    synchronized long drainNanos(double unmeasuredNanos)
    {
        this.unmeasuredNanos = unmeasuredNanos;
        updateDrain();
        return drainNanos;
    }

    /**
     * Adds the indexer time counted lately and its entries, for the average service time of the node.
     *
     * @param nanosAndEntries the sums, to which the two are added
     */
    synchronized void addServed(double[] nanosAndEntries)
    {
        for (int i = 0; i < measuredNanos.length; i++)
        {
            nanosAndEntries[0] += measuredNanos[i];
            nanosAndEntries[1] += measuredEntries[i];
        }
    }

    /**
     * Counts the shard, as last {@linkplain #measure measured}, in the effective backlog limit of the node.
     */
    void addTo(BacklogLimit limit)
    {
        ShardStatistics current = statistics;
        if (current != null)
            limit.add(current, shard.engine().role());
    }

    /**
     * Compares the merge backlog of the shard, as last {@linkplain #measure measured}, with the effective backlog limit
     * of the node. A serving shard counts as full once its backlog passes 3 times the limit, until it is back under 1.5
     * times; a shard that does not serve yet once it passes the limit, until it is back at it. Above 1.5 times the
     * backlog closes admission. A shard that a truncate empties has no backlog.
     *
     * @param limit the effective backlog limit, in segments
     */
    synchronized void updateBacklog(int limit)
    {
        ShardStatistics current = statistics;
        if (current == null)
            return;
        long backlog = truncating ? 0 : current.backlogSegments();
        boolean serving = shard.engine().role() == ShardRole.SERVING;
        backlogOverLimit = backlog > limit;
        backlogClosesAdmission = 2 * backlog > 3L * limit;
        if (serving)
            backlogFull = backlogFull ? 2 * backlog >= 3L * limit : backlog > 3L * limit;
        else
            backlogFull = backlog > limit;
    }

    /**
     * @return the bytes of the segments of the merge backlog, as last {@linkplain #measure measured}; 0 for a shard
     * that has failed, which merges nothing any more
     */
    synchronized long backlogBytes()
    {
        ShardStatistics current = statistics;
        return current == null || truncating || failed ? 0 : current.backlogBytes();
    }

    /**
     * @return the pressure on the shard now, from what it holds, what the node holds as last measured, the room of
     * the table in the space of the write entries and the merge backlog. Without a lock, as every term is kept ready by
     * the threads that change it.
     */
    public Pressure pressure()
    {
        long thirdNanos = pool.flushWaitNanos() / 3;
        IndexerPool.Load load = pool.load();
        long drain = drainNanos;
        int drainTerm = drainPercent(drain, thirdNanos);
        int nodeTerm = nodePercent(load, thirdNanos);
        boolean aboveAverage = isAboveAverage(drain, load);
        TableQueues current = table;
        int spaceTerm = current == null ? 0 : current.spaceFill();
        return new Pressure(drainTerm, nodeTerm, spaceTerm, backlogClosesAdmission ? 100 : 0, aboveAverage,
                            backlogFull);
    }

    private int drainPercent(long drain, long thirdNanos)
    {
        return Math.max(Pressure.percent(drain, thirdNanos), pressureFloor);
    }

    private int nodePercent(IndexerPool.Load load, long thirdNanos)
    {
        return Pressure.percent(load.drainNanos / pool.threads(), thirdNanos);
    }

    private static boolean isAboveAverage(long drain, IndexerPool.Load load)
    {
        return load.queues > 0 && drain > (double) load.drainNanos / load.queues;
    }

    /**
     * @return the pressure that the shard reports to coordinators, in percent: the highest term of {@link #pressure},
     * or how long its oldest live write has really waited, when that is more. None for a shard that does not serve yet,
     * which is built beside the serving one. Asked for every write of a coordinator that is a replica: it takes no lock
     * and makes no object.
     */
    public int reportedPressure()
    {
        if (shard.engine().role() != ShardRole.SERVING)
            return 0;
        long thirdNanos = pool.flushWaitNanos() / 3;
        TableQueues current = table;
        int estimate = Math.max(drainPercent(drainNanos, thirdNanos), nodePercent(pool.load(), thirdNanos));
        int time = Math.max(estimate, Pressure.percent(measuredWaitNanos, thirdNanos));
        int room = current == null ? 0 : current.spaceFill();
        return Math.max(Math.max(time, room), backlogClosesAdmission ? 100 : 0);
    }

    /** @return whether the shard asks the coordinators to refuse its writes for this node alone */
    boolean closesAdmission()
    {
        TableQueues current = table;
        return current != null && shard.engine().role() == ShardRole.SERVING && current.closesAdmission();
    }

    /**
     * @return whether a live entry is dropped rather than queued: the shard is over its ceiling, or full for its merge
     * backlog. The room in the space is checked when an entry is charged to it. It makes no object, and takes no lock
     * while the shard keeps up.
     */
    boolean dropsLiveEntries()
    {
        return backlogFull || isOverCeiling();
    }

    /**
     * @return whether the oldest live write that the shard holds has waited as long as a flush waits for the shards at
     * the longest. It takes the lock only once that can be true.
     */
    boolean isOverCeiling()
    {
        long flushWaitNanos = pool.flushWaitNanos();
        // not under the pressure limit, for a flush wait shorter than the settings accept
        long ceiling = Math.max(flushWaitNanos / 3, FlushBudget.longestShardsNanos(flushWaitNanos));
        if (liveWaitFloorNanos >= ceiling)
            return true;
        return pool.waitClock().nanos() - noLiveWriteBefore >= ceiling && liveWaitNanos() >= ceiling;
    }

    /** @return how long the oldest live write, queued or taken, has waited, 0 when the shard holds none */
    private synchronized long liveWaitNanos()
    {
        long now = pool.waitClock().nanos();
        long oldest = now;
        for (ArrayDeque<QueueEntry>[] lanes : queued)
        {
            if (lanes == null)
                continue;
            for (Lane lane : LIVE_LANES)
            {
                ArrayDeque<QueueEntry> entries = lanes[lane.ordinal()];
                if (entries != null && !entries.isEmpty())
                    oldest = Math.min(oldest, entries.peekFirst().waitsSince);
            }
        }
        for (List<QueueEntry> batch : takenEntries)
        {
            if (batch == null)
                continue;
            for (QueueEntry entry : batch)
            {
                if (servedOf(entry) == Served.LIVE)
                    oldest = Math.min(oldest, entry.waitsSince);
            }
        }
        // whatever is queued from now on is queued later
        noLiveWriteBefore = oldest;
        return now - oldest;
    }

    /**
     * @return whether the shard is full for the time it needs to apply what it holds, or for that of the node when it
     * holds more than the average. Without a lock.
     */
    boolean isFullByTime()
    {
        long thirdNanos = pool.flushWaitNanos() / 3;
        long drain = drainNanos;
        if (drainPercent(drain, thirdNanos) >= 100)
            return true;
        IndexerPool.Load load = pool.load();
        return isAboveAverage(drain, load) && nodePercent(load, thirdNanos) >= 100;
    }

    /**
     * @return the time that one indexer thread needs to apply what the shard holds, as last estimated, in nanoseconds.
     * Without a lock.
     */
    long workNanos()
    {
        return drainNanos;
    }

    /**
     * @return whether the merge backlog makes the shard count as full, see {@link #updateBacklog}
     */
    boolean isBacklogFull()
    {
        return backlogFull;
    }

    /**
     * @return whether the merge backlog is over the effective limit, see {@link #updateBacklog}
     */
    boolean isBacklogOverLimit()
    {
        return backlogOverLimit;
    }

    /**
     * @return whether a build, a background task or a purge replacement may give the shard an entry now: its merge
     * backlog is at most the effective limit and it is not full
     */
    public boolean mayBuild()
    {
        return !backlogOverLimit && !pressure().isFull();
    }

    /**
     * @return the pressure, in percent, from which a build waits: under the one that closes admission, so that a build
     * alone has no write refused
     */
    public static int maxBuildPressure()
    {
        int highMark = DatabaseDescriptor.getRawConfig().json_index.admission_high_mark;
        return Math.max(1, Math.min(MAX_BUILD_PRESSURE, highMark - BUILD_PRESSURE_MARGIN));
    }

    /**
     * @return whether the shard takes what a build reads now: it {@linkplain #mayBuild may} and is under {@link
     * #maxBuildPressure}
     */
    public boolean takesBuild()
    {
        return mayBuild() && pressure().percent() < maxBuildPressure();
    }

    /**
     * Makes the time to apply what the shard holds count as at least this pressure.
     */
    @VisibleForTesting
    public void setPressureFloor(int percent)
    {
        pressureFloor = percent;
    }

    /**
     * Makes the oldest live write count as having waited at least this long, also when the shard holds none.
     */
    @VisibleForTesting
    public void setLiveWaitFloor(long time, TimeUnit unit)
    {
        liveWaitFloorNanos = unit.toNanos(time);
    }

    /** @return the base reads of refresh entries that failed, each leaving a placeholder without a version */
    public long failedReads()
    {
        return failedReads.sum();
    }

    /** @return the measures of the size of the shard that failed */
    public long failedMeasures()
    {
        return failedMeasures.sum();
    }

    /**
     * The shard takes no entry any more: those queued are dropped, and the barriers pass once those in flight are
     * applied. What the shard missed is for its rebuild.
     */
    public void fail(Throwable cause)
    {
        List<QueueEntry> dropped;
        synchronized (this)
        {
            if (failed)
                return;
            failed = true;
            failure = cause;
            dropped = dropQueued();
        }
        logger.error("The shard {} takes no entry any more; {} queued entries are dropped", shard, dropped.size(),
                     cause);
    }

    /**
     * Starts a truncate of the table: the entries queued now are dropped and given back to their spaces, without
     * counting as dropped, as their rows are truncated, the gaps are forgotten, and no thread takes a part until
     * {@link #truncate} ends. The entries queued from now on wait for it.
     *
     * @return a barrier that passes once the batches that threads apply now have ended
     */
    public synchronized Barrier truncating()
    {
        truncating = true;
        startedTruncates++;
        dropQueued();
        // the rows of the epochs that a flush did not wait for are truncated, or built from the table
        gaps.clear();
        setMissesWrites(false);
        // the segments go too: what is written from now on is not dropped for them
        updateBacklog(pool.backlogLimit());
        return barrier();
    }

    /**
     * Empties the shard for a truncate, once the barrier of {@link #truncating} has passed: deletes every document,
     * refreshes, forgets the versions of the keys and commits. A shard that this fails to empty fails. Threads take
     * parts again afterwards. The whole counts as work in the data directory of the shard, as {@link #refresh} does.
     */
    public void truncate(long bootCounter, long journalSequence)
    {
        IndexerPool.DirectoryWork work = pool.workStarted(dataDirectory);
        boolean written = false;
        try
        {
            synchronized (refreshLock)
            {
                engine.deleteAll();
                appliedChanges.incrementAndGet();
                for (ShardVectors index : vectors)
                    index.deleted(ShardSlices.tokens(slice()));
                written = refreshLocked();
                // a refresh that follows a failed one keeps the versions put since; after the refresh, which shows
                // the shard empty: until then a reader may still show the documents
                versions.clear();
            }
            written |= commit(bootCounter, journalSequence);
            // before the truncate ends: the segments measured before it do not count, and the shard has no backlog
            // until it is measured again
            synchronized (this)
            {
                truncates++;
                statistics = null;
            }
        }
        catch (Throwable t)
        {
            fail(t);
        }
        finally
        {
            work.ended(written);
            synchronized (this)
            {
                truncating = false;
            }
            pool.signal();
        }
    }

    /**
     * The queue takes no entry any more, and no thread takes a part of it: those queued are dropped, and so are those
     * that a thread gives back. A thread that applies a batch goes on: {@link #barrier} passes once it is done.
     *
     * @return the entries dropped
     */
    public int close()
    {
        List<QueueEntry> dropped;
        synchronized (this)
        {
            if (closed)
                return 0;
            closed = true;
            dropped = dropQueued();
        }
        return dropped.size();
    }

    /** Guarded by this. */
    private List<QueueEntry> dropQueued()
    {
        List<QueueEntry> dropped = new ArrayList<>();
        for (ArrayDeque<QueueEntry>[] lanes : queued)
        {
            if (lanes == null)
                continue;
            for (ArrayDeque<QueueEntry> entries : lanes)
            {
                if (entries != null)
                {
                    dropped.addAll(entries);
                    entries.clear();
                }
            }
        }
        leave(dropped);
        leaveParked(new ArrayList<>(waitingReads));
        dropped.addAll(waitingReads);
        waitingReads.clear();
        hasRefusedReads = false;
        pendingRefreshes.clear();
        queuedCount = 0;
        return dropped;
    }

    @Override
    public String toString()
    {
        return shard.toString();
    }

    /**
     * Passes when the entries queued before it have left the queue and been given back to their spaces.
     */
    public static final class Barrier
    {
        private final long sequence;
        /** Guarded by the queue. */
        private int remaining;
        private final CountDownLatch passed = CountDownLatch.newCountDownLatch(1);

        private Barrier(long sequence, int remaining)
        {
            this.sequence = sequence;
            this.remaining = remaining;
        }

        public boolean isPassed()
        {
            return passed.count() == 0;
        }

        /**
         * @return whether it passed within the time
         */
        public boolean await(long timeout, TimeUnit unit) throws InterruptedException
        {
            return passed.await(timeout, unit);
        }
    }
}
