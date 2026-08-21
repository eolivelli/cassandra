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

package org.apache.cassandra.index.sai.aggregation;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import javax.annotation.Nullable;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.memtable.ShardedSkipListMemtable;
import org.apache.cassandra.db.memtable.SkipListMemtable;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.memtable.TrieMemtableStage1;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.index.sai.memory.MemtableIndex;
import org.apache.cassandra.index.sai.plan.QueryView;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableReaderWithFilter;

/**
 * Analyzes the sources of a partial-aggregate pushdown {@link QueryView} (sstables + memtables) for potential
 * <em>staleness</em>: SAI postings are per-sstable-segment and immutable, so a row that was updated (its indexed
 * value changed) or deleted after the posting was written is still listed under its old term, and only a newer
 * source (a newer version of the row, or a tombstone covering it) can reveal that. Aggregating directly from
 * postings is therefore only exact when no source can shadow another source's postings (nor its own, via its own
 * tombstones).
 * <p>
 * The analysis is deliberately conservative: every signal errs on the side of declaring a posting possibly-stale
 * ("conflicted"), never the other way around. The signals per source are:
 * <ul>
 *   <li><b>primary key range</b>: sstable {@code first}/{@code last} keys; memtable
 *   {@link Memtable#minPartitionKey()}/{@link Memtable#maxPartitionKey()}. An unknown range is treated as covering
 *   the whole ring (except for memtables captured as provably empty, which cover nothing).</li>
 *   <li><b>tombstones</b>: {@link SSTableReader#mayHaveTombstones()} (from {@code StatsMetadata}: its
 *   {@code minLocalDeletionTime} is only set when some cell/row/range/partition deletion or TTL was written, so it
 *   also conservatively covers TTL data that may expire); for memtables,
 *   {@link Memtable#getMinLocalDeletionTime()}, which is fed by the {@code EncodingStats} of every applied update
 *   and therefore reflects deletions and TTLs that never reach the memtable <em>index</em> (SAI memtable indexes
 *   never see partition deletions or range tombstones: the write-path indexer only initializes the index for
 *   them). {@code Long.MAX_VALUE} means "no deletion or TTL was applied": {@code TrieMemtable} merges with
 *   {@link EncodingStats#mergeMinLocalDeletionTime}, and {@code SkipListMemtable}/{@code ShardedSkipListMemtable}
 *   fold each update's {@code EncodingStats#minLocalDeletionTime} epoch-aware (skipping the
 *   {@link EncodingStats#NO_STATS} "no deletion" 2015 epoch carried by deletion-free updates, which would
 *   otherwise pin the minimum below any genuine deletion's local deletion time). Any other value is treated as a
 *   tombstone signal.</li>
 *   <li><b>in-place mutations</b> (memtables only): the {@link MemtableIndex#updateCount()}/
 *   {@link MemtableIndex#removalCount()} write-path counters. Row-level updates and deletes of memtable-resident
 *   rows are applied in place by the memtable index (the write path passes the old value), so the memtable index is
 *   normally exact for them; the counters are used as a defensive extra signal in exact mode (a mutated memtable
 *   falls back to per-row verification, which is always correct) but deliberately not in the
 *   {@code assume_immutable} tripwire (an in-place update cannot over-count a single-source view).</li>
 * </ul>
 * A posting primary key {@code p} read from source {@code S} is <b>conflicted</b> iff {@code S} has self-risk
 * (tombstones / in-place mutations) or any <em>other</em> source may contain the partition of {@code p} — decided
 * per-key by the sstable bloom filter (no false negatives) when available, and for memtables by a live
 * per-key {@link Memtable#getPartition} lookup behind the captured-emptiness and key-range pre-filters (a
 * racing write is covered by the seqlock post-validation). Non-conflicted postings are provably the only and newest version of their row and can be aggregated
 * straight from the index; conflicted ones must be verified by materializing the reconciled row.
 * <p>
 * <b>Concurrent writes (seqlock-style post-validation)</b>: sstables are immutable, but memtables keep taking
 * writes while a scan runs, and the memtable trie iterators are live (weakly consistent), so a write racing the
 * scan can surface rows the analysis never saw (e.g. an update {@code K: 'a' -> 'b'} whose old value sits in an
 * sstable counted by the fast path would double-count {@code K}). To keep exactness, the analysis captures a
 * per-memtable fingerprint at {@link #analyze} time ({@link Memtable#operationCount()}, the raw
 * {@link Memtable#getMinLocalDeletionTime()}, min/max partition keys, the index insertion/update/removal counters
 * and index emptiness); after the scan the caller re-reads and compares via {@link Analysis#memtablesChanged()},
 * and on any delta discards the pass's result and retries — first with a freshly captured analysis (whose new
 * fingerprints and per-key verdicts see the racing write), and after the retry budget with
 * {@link Analysis#divertAll()} (every posting resolved through the reconciling read path, which is exact under
 * any interleaving since diverted keys are deduplicated and each read once in its reconciled, current state).
 * Memtables captured with an empty index are never iterated by the scan
 * (the captured verdict is used, not a live re-check), which is exact by serialization: nothing of theirs is
 * counted, so a write racing the scan is simply read as not-yet-applied.
 * <p>
 * <b>Residual window</b>: memtable implementations publish their operation/stats counters immediately <em>after</em>
 * the trie content becomes visible to readers (e.g. {@code TrieMemtable.MemtableShard#put} merges
 * {@code shard.stats} and bumps {@code currentOperations} in a finally block right after {@code data.apply}), so a
 * writer descheduled between publishing content and publishing the counters for the whole duration of the scan
 * could theoretically evade the post-validation. The window is a few instructions wide under a write lock and the
 * validation runs after the entire merge phase; closing it fully would require restructuring the memtable write
 * path (incrementing a sequence before and after the trie mutation).
 */
public class StalenessDetector
{
    /**
     * Analyzes all the sources of the given query view. Note that this deliberately includes ALL the sstables and
     * memtables of the view fragment, not just the ones with content indexed for the grouped column: a
     * tombstone-only sstable (or memtable) has no index content, but its tombstones can still shadow indexed rows
     * of the other sources. Memtables are captured even when provably empty, so that the scan can reuse the
     * captured verdict instead of racily re-checking emptiness.
     */
    public static Analysis analyze(QueryView view)
    {
        List<Source> sources = new ArrayList<>(view.viewFragment.sstables.size() + view.memtableIndexes.size());
        for (SSTableReader sstable : view.viewFragment.sstables)
            sources.add(Source.forSSTable(sstable));
        for (MemtableIndex index : view.memtableIndexes)
            sources.add(Source.forMemtable(index));
        return new Analysis(sources);
    }

    /**
     * Whether the given memtable minimum local deletion time indicates that some deletion (cell, row, range or
     * partition) or TTL was applied. {@code Long.MAX_VALUE} means nothing was applied or every applied update was
     * deletion-free: all memtable implementations fold per-update {@code EncodingStats} minima epoch-aware
     * ({@code TrieMemtable} via {@link EncodingStats#mergeMinLocalDeletionTime}, the skiplist memtables by
     * skipping the {@link EncodingStats#NO_STATS} "no deletion" default of deletion-free updates), so any other
     * value — including the 2015 serialization epoch, should a genuine deletion actually carry it — is
     * conservatively treated as a tombstone signal.
     */
    static boolean hasTombstoneSignal(long minLocalDeletionTime)
    {
        return minLocalDeletionTime != Long.MAX_VALUE;
    }

    /**
     * A staleness source: one sstable or one memtable of the query view.
     */
    static final class Source
    {
        /** The sstable reader or memtable this source describes, used as the lookup identity. */
        final Object owner;
        /** Smallest/largest partition key the source may contain; {@code null} means unknown (covers everything). */
        @Nullable
        final DecoratedKey minKey;
        @Nullable
        final DecoratedKey maxKey;
        /** Whether the source may contain tombstones (or TTL data) shadowing its own or other postings. */
        final boolean mayHaveTombstones;
        /**
         * Whether the source's memtable index performed in-place updates/removals (or does not track them);
         * always false for sstables.
         */
        final boolean inPlaceMutations;
        /** Bloom filter for exact-per-key "may contain this partition" checks, when available. */
        @Nullable
        final SSTableReaderWithFilter filtered;

        /** The memtable index of a memtable source ({@code null} for sstables), used for post-scan validation. */
        @Nullable
        final MemtableIndex index;
        /**
         * Whether the memtable was provably empty at capture time (no partitions at all: not even tombstones).
         * An empty capture covers nothing (it does not overlap or contain anything) and is never scanned.
         */
        final boolean capturedEmpty;
        /** Whether the memtable index had no indexed content at capture time; such memtables are never scanned. */
        final boolean capturedIndexEmpty;
        // Captured memtable fingerprint for the seqlock-style post-scan validation (zero for sstables)
        final long capturedOperationCount;
        final long capturedMinLocalDeletionTime;
        final long capturedInsertionCount;
        final long capturedUpdateCount;
        final long capturedRemovalCount;

        private Source(Object owner,
                       DecoratedKey minKey,
                       DecoratedKey maxKey,
                       boolean mayHaveTombstones,
                       boolean inPlaceMutations,
                       SSTableReaderWithFilter filtered,
                       MemtableIndex index,
                       boolean capturedEmpty,
                       boolean capturedIndexEmpty,
                       long capturedOperationCount,
                       long capturedMinLocalDeletionTime,
                       long capturedInsertionCount,
                       long capturedUpdateCount,
                       long capturedRemovalCount)
        {
            this.owner = owner;
            this.minKey = minKey;
            this.maxKey = maxKey;
            this.mayHaveTombstones = mayHaveTombstones;
            this.inPlaceMutations = inPlaceMutations;
            this.filtered = filtered;
            this.index = index;
            this.capturedEmpty = capturedEmpty;
            this.capturedIndexEmpty = capturedIndexEmpty;
            this.capturedOperationCount = capturedOperationCount;
            this.capturedMinLocalDeletionTime = capturedMinLocalDeletionTime;
            this.capturedInsertionCount = capturedInsertionCount;
            this.capturedUpdateCount = capturedUpdateCount;
            this.capturedRemovalCount = capturedRemovalCount;
        }

        static Source forSSTable(SSTableReader sstable)
        {
            return new Source(sstable,
                              sstable.first,
                              sstable.last,
                              sstable.mayHaveTombstones(),
                              false,
                              sstable instanceof SSTableReaderWithFilter ? (SSTableReaderWithFilter) sstable : null,
                              null, false, false, 0, 0, 0, 0, 0);
        }

        /**
         * Builds the source of a memtable index, capturing the fingerprint used both for the staleness verdicts
         * and for the post-scan validation ({@link #changedSinceCapture()}). Every signal is read exactly once
         * here: the scan must reuse the captured verdicts (via {@link Analysis#shouldScanMemtable}) rather than
         * re-reading the live memtable, so that a write landing between analysis and scan cannot make the scan see
         * data the analysis never accounted for.
         */
        static Source forMemtable(MemtableIndex index)
        {
            Memtable memtable = index.getMemtable();
            DecoratedKey minKey = memtable.minPartitionKey();
            DecoratedKey maxKey = memtable.maxPartitionKey();
            long operationCount = memtable.operationCount();
            // Any deletion (cell, row, range or partition) or TTL applied to the memtable lowers its min local
            // deletion time below the "no deletion" defaults. This is the only reliable memtable tombstone signal:
            // partition deletions and range tombstones are invisible to the memtable *index*. Implementations not
            // known to track it return the untouched Long.MAX_VALUE default, indistinguishable from "no
            // deletions" — those are conservatively treated as always tombstone-bearing (exactness is preserved,
            // only the provably-clean fast path is lost).
            long minLocalDeletionTime = memtable.getMinLocalDeletionTime();
            boolean tombstones = !tracksMinLocalDeletionTime(memtable) || hasTombstoneSignal(minLocalDeletionTime);
            long insertions = index.insertionCount();
            long updates = index.updateCount();
            long removals = index.removalCount();
            // Defensive: negative counters mean the index implementation does not track mutations.
            boolean mutated = updates != 0 || removals != 0;
            boolean indexEmpty = index.isEmpty();
            boolean empty = minKey == null && maxKey == null && !tombstones && indexEmpty;
            return new Source(memtable, minKey, maxKey, tombstones && !empty, mutated && !empty, null,
                              index, empty, indexEmpty,
                              operationCount, minLocalDeletionTime, insertions, updates, removals);
        }

        /**
         * Whether the memtable implementation is known to surface deletions and TTLs through
         * {@link Memtable#getMinLocalDeletionTime()}. {@code PersistentMemoryMemtable} is covered by the
         * {@code SkipListMemtable} check; any other implementation must be added here only once verified to
         * fold {@code EncodingStats.minLocalDeletionTime} (epoch-aware) into that method.
         */
        private static boolean tracksMinLocalDeletionTime(Memtable memtable)
        {
            return memtable instanceof TrieMemtable
                   || memtable instanceof TrieMemtableStage1
                   || memtable instanceof SkipListMemtable
                   || memtable instanceof ShardedSkipListMemtable;
        }

        /** Whether this source may shadow its own postings (its tombstones/mutations may hide indexed rows). */
        boolean selfRisk()
        {
            return mayHaveTombstones || inPlaceMutations;
        }

        /** Whether this source may contain the given partition key (bloom-checked for sstables, never a false no). */
        boolean mayContain(DecoratedKey key)
        {
            if (capturedEmpty)
                return false;
            if (minKey != null && key.compareTo(minKey) < 0)
                return false;
            if (maxKey != null && key.compareTo(maxKey) > 0)
                return false;
            // Within the key range: ask the bloom filter when we have one (bloom filters cover every partition
            // written to the sstable, including tombstone-only partitions).
            if (filtered != null)
                return filtered.getFilter().isPresent(key);
            // Memtables have no bloom filter, and with a random partitioner even a handful of rows span
            // essentially the whole ring, so range containment alone would divert every posting of every
            // overlapping sstable into the conflict sink (overflowing max_conflict_rows on any large table with
            // a live memtable). Ask the memtable for the partition instead: the lookup is live, but the seqlock
            // post-validation ({@link #changedSinceCapture}) DISCARDS the pass's result whenever the memtable
            // changed since the analysis captured its fingerprint — the scan is then retried with a fresh
            // analysis (or, after the retry budget, with divertAll) — so a racing write cannot be missed.
            if (owner instanceof Memtable)
                return ((Memtable) owner).getPartition(key) != null;
            // Unknown source shape: stay conservative.
            return true;
        }

        /** Whether the key ranges of the two sources overlap (unknown ranges overlap everything). */
        boolean overlaps(Source other)
        {
            if (capturedEmpty || other.capturedEmpty)
                return false;
            if ((minKey != null && other.maxKey != null && minKey.compareTo(other.maxKey) > 0)
                || (other.minKey != null && maxKey != null && other.minKey.compareTo(maxKey) > 0))
                return false;
            return true;
        }

        /**
         * Whether the memtable of this source changed since {@link #forMemtable} captured its fingerprint. Only
         * meaningful for memtable sources whose index content was actually scanned: skipped memtables (captured
         * empty index) never contribute anything to the scan, so a concurrent write to them is simply read as
         * not-yet-applied, and sstables are immutable.
         */
        boolean changedSinceCapture()
        {
            if (index == null || capturedIndexEmpty)
                return false;
            Memtable memtable = (Memtable) owner;
            return memtable.operationCount() != capturedOperationCount
                   || memtable.getMinLocalDeletionTime() != capturedMinLocalDeletionTime
                   || index.insertionCount() != capturedInsertionCount
                   || index.updateCount() != capturedUpdateCount
                   || index.removalCount() != capturedRemovalCount
                   || index.isEmpty() != capturedIndexEmpty
                   || !Objects.equals(memtable.minPartitionKey(), minKey)
                   || !Objects.equals(memtable.maxPartitionKey(), maxKey);
        }
    }

    /**
     * The result of analyzing a query view: per-source and whole-view staleness verdicts.
     */
    public static final class Analysis
    {
        private final List<Source> sources;
        /** Identity lookup for {@link #sourceFor}, called once per posting key on the conflict-check hot path. */
        private final java.util.IdentityHashMap<Object, Source> sourcesByOwner;
        private final boolean provablyClean;
        private final long riskBits;
        /** When true, every posting of every source is treated as conflicted (see {@link #divertAll()}). */
        private final boolean divertAll;

        private Analysis(List<Source> sources)
        {
            this(sources, false);
        }

        private Analysis(List<Source> sources, boolean divertAll)
        {
            this.sources = sources;
            this.sourcesByOwner = new java.util.IdentityHashMap<>(sources.size());
            for (Source source : sources)
                this.sourcesByOwner.put(source.owner, source);
            this.divertAll = divertAll;

            boolean clean = true;
            boolean anyTombstones = false;
            boolean anyOverlap = false;
            for (int i = 0; i < sources.size(); i++)
            {
                Source source = sources.get(i);
                anyTombstones |= source.mayHaveTombstones;
                clean &= !source.selfRisk();
                for (int j = i + 1; j < sources.size(); j++)
                {
                    if (source.overlaps(sources.get(j)))
                    {
                        anyOverlap = true;
                        clean = false;
                    }
                }
            }
            this.provablyClean = clean && !divertAll;
            this.riskBits = (anyTombstones ? GroupScanExecutor.RISK_TOMBSTONES : 0)
                            | (anyOverlap ? GroupScanExecutor.RISK_OVERLAPPING_SOURCES : 0);
        }

        /**
         * Whether pure index-side aggregation over this view is provably exact: no source can shadow another
         * source's postings (pairwise disjoint key ranges) nor its own (no tombstone or in-place-mutation signals).
         */
        public boolean provablyClean()
        {
            return provablyClean;
        }

        /**
         * The {@code assume_immutable} tripwire risk bits of this view (see
         * {@link GroupScanExecutor#RISK_TOMBSTONES} and {@link GroupScanExecutor#RISK_OVERLAPPING_SOURCES}).
         * Unlike the exact-mode conflict analysis, the tripwire does not consider in-place memtable index
         * mutations: they are applied in place and cannot over-count on their own.
         */
        public long riskBits()
        {
            return riskBits;
        }

        /**
         * Whether the postings of the given source (identified by its {@link SSTableReader} or {@link Memtable})
         * must be classified per primary key: true when the source has self-risk or overlaps any other source. When
         * false, no posting of the source can possibly be stale and per-term counts can be used as-is.
         */
        public boolean needsPerKeyChecks(Object owner)
        {
            if (divertAll)
                return true;
            Source source = sourceFor(owner);
            if (source == null)
                return true; // unknown source: be conservative
            if (source.selfRisk())
                return true;
            for (Source other : sources)
            {
                if (other != source && source.overlaps(other))
                    return true;
            }
            return false;
        }

        /**
         * Whether a posting for the given partition key, read from the given source, is possibly stale and must be
         * verified by materializing the reconciled row.
         */
        public boolean isConflicted(Object owner, DecoratedKey key)
        {
            if (divertAll)
                return true;
            Source source = sourceFor(owner);
            if (source == null || source.selfRisk())
                return true;
            for (Source other : sources)
            {
                if (other != source && other.mayContain(key))
                    return true;
            }
            return false;
        }

        /**
         * Whether the analysis captured the given memtable index as one of its sources. Always true for the view
         * the analysis was built from; a scan encountering an unknown memtable must divert all its postings into
         * the conflict sink (the analysis cannot vouch for any of them).
         */
        public boolean knowsMemtable(MemtableIndex index)
        {
            return sourceFor(index.getMemtable()) != null;
        }

        /**
         * Whether the scan should iterate the given memtable index, using the emptiness captured at
         * {@link #analyze} time. The captured verdict is deliberately used instead of a live
         * {@link MemtableIndex#isEmpty()} re-check: a write landing between analysis and scan must not make the
         * scan iterate (and count, without conflict checks) a memtable the analysis proved empty and excluded.
         * Skipping is exact by serialization: nothing of the memtable is counted, so the racing write is read as
         * not-yet-applied. Unknown memtables (never captured) are conservatively scanned; the caller must divert
         * all their postings.
         */
        public boolean shouldScanMemtable(MemtableIndex index)
        {
            Source source = sourceFor(index.getMemtable());
            if (source == null)
                return true; // unknown source: scan it, but only ever with all postings diverted
            return !source.capturedIndexEmpty;
        }

        /**
         * Seqlock-style post-scan validation: whether any scanned memtable changed since the analysis captured its
         * fingerprint. When true, the scan may have raced a write in a way that double-counts (the live trie
         * iterators can surface rows the captured key ranges/counters never accounted for): the pass's result
         * must be discarded and the scan retried — with a freshly captured analysis, or (once the caller's retry
         * budget is spent) with {@link #divertAll()}, which needs no further validation.
         */
        public boolean memtablesChanged()
        {
            for (Source source : sources)
            {
                if (source.changedSinceCapture())
                    return true;
            }
            return false;
        }

        /**
         * A view of this analysis that treats every posting of every source as conflicted, preserving the captured
         * per-memtable scan verdicts. Used to rerun a scan whose post-validation detected a racing memtable write:
         * with every posting diverted, the result is assembled exclusively from deduplicated reconciling row reads
         * and is exact under any further concurrent writes.
         */
        public Analysis divertAll()
        {
            return new Analysis(sources, true);
        }

        @Nullable
        private Source sourceFor(Object owner)
        {
            return sourcesByOwner.get(owner);
        }
    }
}
