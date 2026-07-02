/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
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
import javax.annotation.Nullable;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.memtable.Memtable;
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
 *   the whole ring.</li>
 *   <li><b>tombstones</b>: {@link SSTableReader#mayHaveTombstones()} (from {@code StatsMetadata}: its
 *   {@code minLocalDeletionTime} is only set when some cell/row/range/partition deletion or TTL was written, so it
 *   also conservatively covers TTL data that may expire); for memtables,
 *   {@link Memtable#getMinLocalDeletionTime()}, which is fed by the {@code EncodingStats} of every applied update
 *   and therefore reflects deletions and TTLs that never reach the memtable <em>index</em> (SAI memtable indexes
 *   never see partition deletions or range tombstones: the write-path indexer only initializes the index for
 *   them).</li>
 *   <li><b>in-place mutations</b> (memtables only): the {@link MemtableIndex#updateCount()}/
 *   {@link MemtableIndex#removalCount()} write-path counters. Row-level updates and deletes of memtable-resident
 *   rows are applied in place by the memtable index (the write path passes the old value), so the memtable index is
 *   normally exact for them; the counters are used as a defensive extra signal in exact mode (a mutated memtable
 *   falls back to per-row verification, which is always correct) but deliberately not in the
 *   {@code assume_immutable} tripwire (an in-place update cannot over-count a single-source view).</li>
 * </ul>
 * A posting primary key {@code p} read from source {@code S} is <b>conflicted</b> iff {@code S} has self-risk
 * (tombstones / in-place mutations) or any <em>other</em> source may contain the partition of {@code p} — decided
 * per-key by the sstable bloom filter (no false negatives) when available, by key range containment otherwise
 * (memtables). Non-conflicted postings are provably the only and newest version of their row and can be aggregated
 * straight from the index; conflicted ones must be verified by materializing the reconciled row.
 */
public class StalenessDetector
{
    /**
     * Analyzes all the sources of the given query view. Note that this deliberately includes ALL the sstables and
     * memtables of the view fragment, not just the ones with content indexed for the grouped column: a
     * tombstone-only sstable (or memtable) has no index content, but its tombstones can still shadow indexed rows
     * of the other sources.
     */
    public static Analysis analyze(QueryView view)
    {
        List<Source> sources = new ArrayList<>(view.viewFragment.sstables.size() + view.memtableIndexes.size());
        for (SSTableReader sstable : view.viewFragment.sstables)
            sources.add(Source.forSSTable(sstable));
        for (MemtableIndex index : view.memtableIndexes)
        {
            Source source = Source.forMemtable(index);
            if (source != null)
                sources.add(source);
        }
        return new Analysis(sources);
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

        private Source(Object owner,
                       DecoratedKey minKey,
                       DecoratedKey maxKey,
                       boolean mayHaveTombstones,
                       boolean inPlaceMutations,
                       SSTableReaderWithFilter filtered)
        {
            this.owner = owner;
            this.minKey = minKey;
            this.maxKey = maxKey;
            this.mayHaveTombstones = mayHaveTombstones;
            this.inPlaceMutations = inPlaceMutations;
            this.filtered = filtered;
        }

        static Source forSSTable(SSTableReader sstable)
        {
            return new Source(sstable,
                              sstable.first,
                              sstable.last,
                              sstable.mayHaveTombstones(),
                              false,
                              sstable instanceof SSTableReaderWithFilter ? (SSTableReaderWithFilter) sstable : null);
        }

        /**
         * Builds the source of a memtable index, or {@code null} if its memtable provably contains nothing (no
         * partitions at all: not even tombstones).
         */
        @Nullable
        static Source forMemtable(MemtableIndex index)
        {
            Memtable memtable = index.getMemtable();
            DecoratedKey minKey = memtable.minPartitionKey();
            DecoratedKey maxKey = memtable.maxPartitionKey();
            // Any deletion (cell, row, range or partition) or TTL applied to the memtable lowers its min local
            // deletion time below the "no deletion" default. This is the only reliable memtable tombstone signal:
            // partition deletions and range tombstones are invisible to the memtable *index*.
            boolean tombstones = memtable.getMinLocalDeletionTime() != Long.MAX_VALUE;
            // Defensive: negative counters mean the index implementation does not track mutations.
            boolean mutated = index.updateCount() != 0 || index.removalCount() != 0;
            if (minKey == null && maxKey == null && !tombstones && index.isEmpty())
                return null;
            return new Source(memtable, minKey, maxKey, tombstones, mutated, null);
        }

        /** Whether this source may shadow its own postings (its tombstones/mutations may hide indexed rows). */
        boolean selfRisk()
        {
            return mayHaveTombstones || inPlaceMutations;
        }

        /** Whether this source may contain the given partition key (bloom-checked for sstables, never a false no). */
        boolean mayContain(DecoratedKey key)
        {
            if (minKey != null && key.compareTo(minKey) < 0)
                return false;
            if (maxKey != null && key.compareTo(maxKey) > 0)
                return false;
            // Within the key range: ask the bloom filter when we have one (bloom filters cover every partition
            // written to the sstable, including tombstone-only partitions); stay conservative otherwise.
            return filtered == null || filtered.getFilter().isPresent(key);
        }

        /** Whether the key ranges of the two sources overlap (unknown ranges overlap everything). */
        boolean overlaps(Source other)
        {
            if ((minKey != null && other.maxKey != null && minKey.compareTo(other.maxKey) > 0)
                || (other.minKey != null && maxKey != null && other.minKey.compareTo(maxKey) > 0))
                return false;
            return true;
        }
    }

    /**
     * The result of analyzing a query view: per-source and whole-view staleness verdicts.
     */
    public static final class Analysis
    {
        private final List<Source> sources;
        private final boolean provablyClean;
        private final long riskBits;

        private Analysis(List<Source> sources)
        {
            this.sources = sources;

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
            this.provablyClean = clean;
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

        @Nullable
        private Source sourceFor(Object owner)
        {
            for (Source source : sources)
            {
                if (source.owner == owner)
                    return source;
            }
            return null;
        }
    }
}
