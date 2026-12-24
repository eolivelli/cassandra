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
import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.LongPredicate;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.json.document.DocumentBuilder;
import org.apache.cassandra.index.json.document.DocumentSettings;
import org.apache.cassandra.index.json.document.DocumentStamp;
import org.apache.cassandra.index.json.document.PathIndexValues;
import org.apache.cassandra.index.json.document.PathIndexer;
import org.apache.cassandra.index.json.engine.AppliedBatch;
import org.apache.cassandra.index.json.engine.DocumentDescription;
import org.apache.cassandra.index.json.engine.DocumentKey;
import org.apache.cassandra.index.json.engine.DocumentUpdate;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.ShardRole;
import org.apache.cassandra.index.json.engine.StoredDocument;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.index.json.model.DocumentVersion;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.index.json.space.ParseBounds;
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
 */
public final class ShardQueue
{
    private static final Logger logger = LoggerFactory.getLogger(ShardQueue.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);

    private static final Lane[] LANES = Lane.values();

    /**
     * Which epochs have ended is not known: the same write again is written again rather than skipped, which costs a
     * write and keeps the document right.
     */
    private static final LongPredicate NO_EPOCH_ENDED = epoch -> false;

    private final IndexerPool pool;
    private final IndexShard shard;
    private final DocumentBuilder builder;
    private final Path shardDirectory;
    private final Path dataDirectory;
    private final DocumentLimits limits;
    private final int sortPaths;
    private final int buckets;

    /** By bucket then lane, made when first used. Guarded by this. */
    private final ArrayDeque<QueueEntry>[][] queued;
    /** Guarded by this. */
    private final Set<Long> flushingEpochs = new HashSet<>();
    /** Guarded by this. */
    private final List<Barrier> barriers = new ArrayList<>();
    /** By part, the bucket that the next batch starts with. Guarded by this. */
    private final int[] nextBucket;
    /** By part. Guarded by this. */
    private final boolean[] taken;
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
    /** Guarded by this. */
    private boolean closed;
    /** Whether the pool was told of entries that no thread looked at since. Guarded by this. */
    private boolean signalled;
    /** The bytes of the shard on disk, as measured last. */
    private volatile long diskBytes;
    private final LongAdder rejectedDocuments = new LongAdder();
    private final LongAdder failedMeasures = new LongAdder();
    private final VersionMap versions = new VersionMap();
    private final Object refreshLock = new Object();
    /** The queues of the table, which take the refresh entries; set once they open, before the first entry. */
    private volatile TableQueues table;

    /**
     * @param settings what the indexes of the table say about the documents
     * @param shardDirectory the directory of the shard, as given to its engine
     * @param dataDirectory the data directory that holds it
     * @param sortPaths the sort paths of the table
     */
    @SuppressWarnings("unchecked")
    public ShardQueue(IndexerPool pool,
                      IndexShard shard,
                      DocumentSettings settings,
                      Path shardDirectory,
                      Path dataDirectory,
                      DocumentLimits limits,
                      int sortPaths)
    {
        this.pool = pool;
        this.shard = shard;
        shard.writtenByQueue();
        // one builder, so one set of dedicated paths, for all the parts
        this.builder = new DocumentBuilder(settings, shard.dedicatedPaths());
        this.shardDirectory = shardDirectory;
        this.dataDirectory = dataDirectory;
        this.limits = limits;
        this.sortPaths = sortPaths;
        this.buckets = pool.threads();
        this.queued = new ArrayDeque[buckets][];
        this.nextBucket = new int[buckets];
        this.taken = new boolean[buckets];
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

    public Range<Token> slice()
    {
        return shard.lastCommit().slice();
    }

    Path shardDirectory()
    {
        return shardDirectory;
    }

    Path dataDirectory()
    {
        return dataDirectory;
    }

    /**
     * Queues an entry, which must be charged already.
     *
     * @return false when the shard has failed or the queue is closed: the entry is not queued and the caller drops it
     */
    boolean offer(QueueEntry entry, Lane lane)
    {
        boolean signal;
        long now = nanoTime();
        synchronized (this)
        {
            if (failed || closed)
                return false;
            entry.sequence = nextSequence++;
            entry.enqueuedNanos = now;
            entry.lane = laneOf(entry, lane);
            lane(bucketOf(entry), entry.lane).addLast(entry);
            queuedCount++;
            signal = !signalled;
            signalled = true;
        }
        if (signal)
            pool.signal();
        return true;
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
     * those queued later, until {@link #flushed}.
     */
    public synchronized void flushing(long epoch)
    {
        if (!flushingEpochs.add(epoch))
            return;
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

    public synchronized boolean hasFailed()
    {
        return failed;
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
        if (failed || closed)
            return -1;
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
     * Takes entries of a part, in the order of the lanes, at least one, as long as the bounds of their heap fit in
     * the given bytes. Once an entry of a bucket does not fit, no entry of a later lane of the bucket is taken: it
     * could be of the same key.
     */
    synchronized List<QueueEntry> take(int part, int maxEntries, long maxBound)
    {
        Preconditions.checkState(taken[part], "Part %s is not taken", part);
        List<QueueEntry> batch = new ArrayList<>();
        long bound = 0;
        int partBuckets = (buckets - part + parts - 1) / parts;
        boolean[] blocked = new boolean[partBuckets];
        for (Lane lane : LANES)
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
                    if (!batch.isEmpty() && bound + next > maxBound)
                    {
                        blocked[i] = true;
                        break;
                    }
                    batch.add(entries.pollFirst());
                    bound += next;
                }
            }
        }
        nextBucket[part] = (nextBucket[part] + 1) % Math.max(1, partBuckets);
        queuedCount -= batch.size();
        inFlight += batch.size();
        return batch;
    }

    /**
     * @return the bytes of heap that the parsed tree of the entry and its description can take, as the space of
     * parsing counts them
     */
    long parseBound(QueueEntry entry)
    {
        long text = entry.valueBytes();
        long tree = text == 0 ? 0 : ParseBounds.NODE.tree(text, limits.maxParsedValues);
        return tree + ParseBounds.NODE.description(text, limits.maxIndexedValues, limits.maxParsedValues, sortPaths);
    }

    /**
     * Gives back a part taken by {@link #claim}, with the entries taken from it, which have been applied or dropped.
     */
    void release(int part, List<QueueEntry> batch)
    {
        synchronized (this)
        {
            Preconditions.checkState(taken[part], "Part %s is not taken", part);
            taken[part] = false;
            takenParts--;
            inFlight -= batch.size();
            leave(batch);
        }
    }

    /**
     * Gives back a part taken by {@link #claim}, with the entries taken from it, which were not applied: they go back
     * to the head of their lanes and stay queued, so the barriers behind them wait. On a shard that has failed since,
     * or a queue closed since, they are dropped.
     */
    void giveBack(int part, List<QueueEntry> batch)
    {
        synchronized (this)
        {
            Preconditions.checkState(taken[part], "Part %s is not taken", part);
            taken[part] = false;
            takenParts--;
            inFlight -= batch.size();
            if (!failed && !closed)
            {
                // by bucket then lane; taken lane by lane and bucket by bucket, they are in the order of their
                // sequence within each group, but for those that a flush moves to another lane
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
                queuedCount += batch.size();
                return;
            }
            leave(batch);
        }
    }

    /**
     * The entries have left the queue: their charges are given back before a barrier that waits for them passes, so
     * that a caller of {@link #barrier} finds them given back. Guarded by this.
     */
    private void leave(List<QueueEntry> entries)
    {
        uncharge(entries);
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
     * Gives back what the entries are charged to, once for each share.
     */
    private static void uncharge(List<QueueEntry> entries)
    {
        QueueSpace.Share share = null;
        long bytes = 0;
        for (QueueEntry entry : entries)
        {
            if (entry.charge != share)
            {
                if (share != null)
                    share.release(bytes);
                share = entry.charge;
                bytes = 0;
            }
            bytes += entry.bytes();
        }
        if (share != null)
            share.release(bytes);
    }

    /**
     * Applies the entries taken in one batch to the shard. A write entry is compared with the stored document of its
     * key under the rules of the base table ({@link VersionRules}): its document takes the place of the stored one,
     * or nothing changes, or a placeholder takes its place and the row is read again. A refresh entry replaces the
     * document with a placeholder without a version. A placeholder keeps the vector fields of the document it replaces.
     * <p>
     * The key is looked up first in the entries of the batch, then in the version map, then in the reader. Only the
     * last change of a key in the batch reaches the engine, as an addition when the lookup found no document.
     * <p>
     * A document that the engine rejects is replaced by a rejected document, with the stamp that the document had and
     * without the content, which every query rechecks against the row; such a document is counted and logged. A
     * placeholder or a rejected document that the engine rejects too fails the shard, rather than leave the key with
     * the document it had.
     * <p>
     * When the version map of the shard takes more than its share of the heap, the shard is refreshed.
     *
     * @throws IllegalStateException when a placeholder or a rejected document is rejected
     */
    void apply(List<QueueEntry> batch) throws IOException
    {
        Map<DocumentKey, Change> changes = new LinkedHashMap<>();
        List<QueueEntry> refreshes = new ArrayList<>();
        try (Lookup lookup = new Lookup())
        {
            for (QueueEntry entry : batch)
            {
                DocumentKey key = keyOf(entry);
                Change previous = changes.get(key);
                VersionMap.Entry stored = previous == null ? lookup.find(key) : previous.entry;
                boolean isStored = previous == null ? stored != null : previous.isStored;
                if (entry.kind() == QueueEntry.Kind.REFRESH)
                {
                    changes.put(key, placeholder(entry, key, stored, isStored));
                    continue;
                }
                DocumentVersion version = VersionRules.versionOf(entry);
                VersionRules.Outcome outcome = VersionRules.decide(version, entry.epoch(), stored, NO_EPOCH_ENDED);
                if (outcome.needsRefresh())
                    refreshes.add(entry);
                if (outcome == VersionRules.Outcome.PLACEHOLDER)
                    changes.put(key, placeholder(entry, key, stored, isStored));
                else if (outcome == VersionRules.Outcome.WRITE || outcome == VersionRules.Outcome.WRITE_AGAIN)
                    changes.put(key, document(entry, key, version, outcome == VersionRules.Outcome.WRITE_AGAIN
                                                                   && stored.isLate(), isStored));
            }
        }

        if (!changes.isEmpty())
            applyChanges(changes);
        // the placeholder is durable: these refresh entries belong to no write, and no flush waits for them
        for (QueueEntry entry : refreshes)
            table.enqueueRefresh(entry.key(), 0);
        refreshIfOver(pool.versionMapShare());
    }

    private void applyChanges(Map<DocumentKey, Change> changes) throws IOException
    {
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
        // once applied, so that the refresh that forgets an entry shows its document
        for (Change change : changes.values())
            versions.put(change.key, change.entry);
    }

    private Change document(QueueEntry entry,
                            DocumentKey key,
                            DocumentVersion version,
                            boolean isLate,
                            boolean isStored)
    {
        DocumentStamp stamp = new DocumentStamp(version, entry.epoch(), isLate);
        DocumentDescription document = entry.isDeletion()
                                       ? builder.tombstone(key, stamp)
                                       : builder.document(key, stamp, entry.value(),
                                                          VersionRules.hasInvalidDeletionTime(entry), PathIndexer.NONE);
        return new Change(key, stamp, isStored, document, isStored ? DocumentUpdate.replace(document)
                                                                    : DocumentUpdate.add(document));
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
            DocumentDescription placeholder = builder.placeholder(key, null, PathIndexValues.NONE);
            return new Change(key, null, isStored, new VersionMap.Entry(null, 0, true, false, null),
                              DocumentUpdate.replaceKeepingVectors(placeholder));
        }
        DocumentDescription placeholder = builder.placeholder(key, null, vectors);
        return new Change(key, null, isStored, placeholder, isStored ? DocumentUpdate.replace(placeholder)
                                                                      : DocumentUpdate.add(placeholder));
    }

    private static DocumentKey keyOf(QueueEntry entry)
    {
        return DocumentBuilder.key(entry.key().getKey(), entry.key().getToken().getLongValue());
    }

    /**
     * Refreshes the shard: what was applied before is visible to the readers acquired afterwards, and the version map
     * forgets it. One refresh at a time: a caller waits for the one that runs. Thread-safe.
     * <p>
     * A shard behind a queue is refreshed only through its queue: a refresh of its engine alone is safe, but leaves the
     * version map holding keys that the reader shows already.
     *
     * @return as {@link org.apache.cassandra.index.json.engine.ShardEngine#refresh}
     */
    public boolean refresh() throws IOException
    {
        synchronized (refreshLock)
        {
            return refreshLocked();
        }
    }

    /**
     * Refreshes the shard when the keys of its version map put since the last refresh take at least these bytes, after
     * the refresh that runs, if any.
     */
    @VisibleForTesting
    void refreshIfOver(long bytes) throws IOException
    {
        if (versions.currentBytes() < bytes)
            return;
        synchronized (refreshLock)
        {
            if (versions.currentBytes() >= bytes)
                refreshLocked();
        }
    }

    /** Guarded by {@link #refreshLock}. */
    private boolean refreshLocked() throws IOException
    {
        versions.beforeRefresh();
        boolean changed = shard.engine().refresh();
        versions.afterRefresh();
        return changed;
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
                return entry;
            long current = versions.refreshes();
            if (reader == null || current != refreshes)
            {
                close();
                refreshes = current;
                reader = shard.engine().acquireReader();
            }
            StoredDocument document = reader.lookup(key);
            return document == null ? null : VersionMap.Entry.of(document);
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
     * Measures the size of the shard, which decides its division; called by a thread that applied entries. When the
     * engine cannot tell, the last size stays and the failure is counted: the shard has not failed for that.
     */
    void measure()
    {
        try
        {
            diskBytes = shard.engine().statistics().diskBytes();
        }
        catch (RuntimeException e)
        {
            failedMeasures.increment();
            noSpamLogger.warn("The size of the shard {} could not be measured; the last one stays: {}", shard, e);
        }
    }

    /** @return the documents that the engine rejected, each replaced by a rejected document */
    public long rejectedDocuments()
    {
        return rejectedDocuments.sum();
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
            dropped = dropQueued();
        }
        logger.error("The shard {} takes no entry any more; {} queued entries are dropped", shard, dropped.size(),
                     cause);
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
        queuedCount = 0;
        leave(dropped);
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
