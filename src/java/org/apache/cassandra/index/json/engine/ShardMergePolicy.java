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
import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.lucene.index.CodecReader;
import org.apache.lucene.index.FilterCodecReader;
import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.MergeTrigger;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.OneMergeWrappingMergePolicy;
import org.apache.lucene.index.SegmentCommitInfo;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.index.SegmentReader;
import org.apache.lucene.index.TieredMergePolicy;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BitSetIterator;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.IOSupplier;
import org.apache.lucene.util.RamUsageEstimator;

/**
 * Chooses the segments to merge: Lucene's tiered policy, with its tiers set here and the sizes of the table, and the
 * tombstones of the index. It is called while the writer is locked.
 * <p>
 * Tombstones are soft deletes that merges keep, until they are removed: a removed tombstone is also a hard delete, and
 * the merge drops it. A removed tombstone counts as a delete to merge, so a segment where only tombstones were removed
 * is merged, and a segment with nothing left is dropped.
 * <p>
 * The purge: at each lookup, a segment whose removed tombstones take more than
 * {@link EngineSettings#purgeMergeThresholdPercent} of its bytes is merged alone, also when the shard is within
 * {@link EngineSettings#deletesPercentAllowed}. There is one such merge per shard at a time, the segment with the
 * largest share first.
 * <p>
 * Each lookup asks for the deletes to merge of every segment. The tombstones of a segment never move, so their
 * positions are read once and kept, in at most a bit per document; the counts are kept per segment, number of deletes
 * and set of hard deletes. The writer copies the set of its hard deletes before it changes one that a reader has, so a
 * set that is the same object has the same content.
 */
final class ShardMergePolicy extends TieredMergePolicy
{
    static final double SEGMENTS_PER_TIER = 10;
    static final int MAX_MERGE_AT_ONCE = 10;
    static final double FLOOR_SEGMENT_MB = 2;
    /**
     * The fewest bytes counted for a document that a merge writes, so that a merge of small documents, such as
     * tombstones, holds no more documents than {@code max_segment_size} of them: the filter of the keys of a merge
     * takes memory per document.
     */
    static final long MIN_DOCUMENT_BYTES = 100;
    /** The bytes that a removed tombstone gives back, at most: the system fields of a document. */
    static final long TOMBSTONE_BYTES = 100;

    /**
     * The tombstones of a segment: those that merges keep, and those that were removed.
     */
    static final class Tombstones
    {
        static final Tombstones NONE = new Tombstones(0, 0);

        final int kept;
        final int removed;

        Tombstones(int kept, int removed)
        {
            this.kept = kept;
            this.removed = removed;
        }
    }

    /**
     * Counts the tombstones of a segment.
     */
    interface Counter
    {
        /**
         * @param deletes the deletes of the segment, soft and hard, those not written yet included
         * @param reader the segment with all its deletes
         */
        Tombstones count(SegmentCommitInfo segment, int deletes, IOSupplier<CodecReader> reader) throws IOException;

        /**
         * @return the last count of the segment, null when it was not counted
         */
        Tombstones last(SegmentCommitInfo segment);
    }

    private final EngineSettings settings;
    private final Counter counter;
    /** The segment of the last purge merge: none other is asked for while it is merging. */
    private volatile String purged;

    @VisibleForTesting
    ShardMergePolicy(EngineSettings settings, Counter counter)
    {
        this.settings = settings;
        this.counter = counter;
        setNoCFSRatio(0);
        setForceMergeDeletesPctAllowed(0);
        setSegmentsPerTier(SEGMENTS_PER_TIER);
        setMaxMergeAtOnce(MAX_MERGE_AT_ONCE);
        setFloorSegmentMB(FLOOR_SEGMENT_MB);
    }

    ShardMergePolicy(EngineSettings settings)
    {
        this(settings, new CachedCounter());
    }

    /**
     * @return the policy for the writer: its merges keep the tombstones that have not been removed
     */
    MergePolicy keepingTombstones()
    {
        return new OneMergeWrappingMergePolicy(this,
                                               merge -> new MergePolicy.OneMerge(merge.segments)
                                               {
                                                   @Override
                                                   public CodecReader wrapForMerge(CodecReader reader)
                                                   throws IOException
                                                   {
                                                       return withTombstones(merge.wrapForMerge(reader));
                                                   }
                                               });
    }

    /**
     * Makes the tombstones live, for the merge to keep them. The merge leaves out those with a hard delete.
     */
    private static CodecReader withTombstones(CodecReader reader) throws IOException
    {
        Bits live = reader.getLiveDocs();
        NumericDocValues tombstones = reader.getNumericDocValues(LuceneDocuments.TOMBSTONE);
        if (live == null || tombstones == null)
            return reader;
        FixedBitSet kept = FixedBitSet.copyOf(live);
        int added = 0;
        for (int document = tombstones.nextDoc();
             document != DocIdSetIterator.NO_MORE_DOCS;
             document = tombstones.nextDoc())
        {
            if (!kept.getAndSet(document))
                added++;
        }
        return added == 0 ? reader : new WithLiveDocs(reader, kept, reader.numDocs() + added);
    }

    private static final class WithLiveDocs extends FilterCodecReader
    {
        private final Bits live;
        private final int count;

        private WithLiveDocs(CodecReader in, Bits live, int count)
        {
            super(in);
            this.live = live;
            this.count = count;
        }

        @Override
        public Bits getLiveDocs()
        {
            return live;
        }

        @Override
        public int numDocs()
        {
            return count;
        }

        @Override
        public CacheHelper getCoreCacheHelper()
        {
            return null;
        }

        @Override
        public CacheHelper getReaderCacheHelper()
        {
            return null;
        }
    }

    /**
     * The documents of a segment that are tombstones, in the smaller of two forms: their numbers, or a bit per
     * document of the segment.
     */
    private static final class Positions
    {
        private static final Positions NONE = new Positions(new int[0], null);

        @Nullable
        private final int[] documents;
        @Nullable
        private final FixedBitSet bits;

        private Positions(@Nullable int[] documents, @Nullable FixedBitSet bits)
        {
            this.documents = documents;
            this.bits = bits;
        }

        private static Positions read(CodecReader reader) throws IOException
        {
            NumericDocValues tombstones = reader.getNumericDocValues(LuceneDocuments.TOMBSTONE);
            if (tombstones == null)
                return NONE;
            // an int takes as much as 32 bits: the positions go to a bitset once they would take more
            int maxPositions = reader.maxDoc() / Integer.SIZE;
            int[] documents = new int[0];
            int count = 0;
            FixedBitSet bits = null;
            for (int document = tombstones.nextDoc();
                 document != DocIdSetIterator.NO_MORE_DOCS;
                 document = tombstones.nextDoc())
            {
                if (bits != null)
                {
                    bits.set(document);
                    continue;
                }
                if (count == maxPositions)
                {
                    bits = new FixedBitSet(reader.maxDoc());
                    for (int next = 0; next < count; next++)
                        bits.set(documents[next]);
                    bits.set(document);
                    documents = null;
                    continue;
                }
                if (count == documents.length)
                    documents = ArrayUtil.grow(documents, count + 1);
                documents[count++] = document;
            }
            if (bits != null)
                return new Positions(null, bits);
            return new Positions(ArrayUtil.copyOfSubArray(documents, 0, count), null);
        }

        private long bytes()
        {
            return documents != null ? RamUsageEstimator.sizeOf(documents) : bits.ramBytesUsed();
        }

        /**
         * @param hardLive the documents without a hard delete, null when all of them
         */
        private Tombstones count(@Nullable Bits hardLive)
        {
            int total = 0;
            int removed = 0;
            if (documents != null)
            {
                total = documents.length;
                if (hardLive != null)
                {
                    for (int document : documents)
                    {
                        if (!hardLive.get(document))
                            removed++;
                    }
                }
            }
            else
            {
                total = bits.cardinality();
                if (hardLive != null)
                {
                    BitSetIterator set = new BitSetIterator(bits, total);
                    for (int document = set.nextDoc();
                         document != DocIdSetIterator.NO_MORE_DOCS;
                         document = set.nextDoc())
                    {
                        if (!hardLive.get(document))
                            removed++;
                    }
                }
            }
            return new Tombstones(total - removed, removed);
        }
    }

    /**
     * The writer gives the segments as they are, with their hard deletes apart; any other reader counts every
     * tombstone as kept, as Lucene would.
     */
    private static Bits hardLiveOf(CodecReader reader)
    {
        return reader instanceof SegmentReader ? ((SegmentReader) reader).getHardLiveDocs() : null;
    }

    /**
     * @return what identifies the set of hard deletes of the segment: the set itself, {@code Boolean.TRUE} when there
     * is none, and the reader when it is not one of the writer
     */
    private static Object hardDeletesOf(CodecReader reader)
    {
        if (!(reader instanceof SegmentReader))
            return reader;
        Bits hardLive = ((SegmentReader) reader).getHardLiveDocs();
        return hardLive == null ? Boolean.TRUE : hardLive;
    }

    private static final class CachedCounter implements Counter
    {
        private static final class Counted
        {
            final Positions tombstones;
            final int deletes;
            /** Weak, so as not to keep a set of hard deletes that the writer has replaced. */
            final WeakReference<Object> hardDeletes;
            final Tombstones counts;

            Counted(Positions tombstones, int deletes, Object hardDeletes, Tombstones counts)
            {
                this.tombstones = tombstones;
                this.deletes = deletes;
                this.hardDeletes = new WeakReference<>(hardDeletes);
                this.counts = counts;
            }
        }

        /** By name of segment: a shard does not use a name again. */
        private final Map<String, Counted> counts = new ConcurrentHashMap<>();

        @Override
        public Tombstones count(SegmentCommitInfo segment, int deletes, IOSupplier<CodecReader> reader)
        throws IOException
        {
            CodecReader read = reader.get();
            Object hardDeletes = hardDeletesOf(read);
            Counted counted = counts.get(segment.info.name);
            if (counted != null && counted.deletes == deletes && counted.hardDeletes.get() == hardDeletes)
                return counted.counts;
            Positions tombstones = counted == null ? Positions.read(read) : counted.tombstones;
            Tombstones result = tombstones.count(hardLiveOf(read));
            counts.put(segment.info.name, new Counted(tombstones, deletes, hardDeletes, result));
            return result;
        }

        @Override
        public Tombstones last(SegmentCommitInfo segment)
        {
            Counted counted = counts.get(segment.info.name);
            return counted == null ? null : counted.counts;
        }

        private long bytes()
        {
            long bytes = 0;
            for (Counted counted : counts.values())
                bytes += counted.tombstones.bytes();
            return bytes;
        }
    }

    /**
     * @return the heap of the positions of the tombstones that the policy keeps, at most a bit per document of the
     * segments with deletes
     */
    long tombstonePositionsBytes()
    {
        return counter instanceof CachedCounter ? ((CachedCounter) counter).bytes() : 0;
    }

    private void readSettings(SegmentInfos infos)
    {
        setMaxMergedSegmentMB(settings.maxSegmentBytes() / (double) (1 << 20));
        setDeletesPctAllowed(settings.deletesPercentAllowed());
        if (counter instanceof CachedCounter)
        {
            Set<String> names = new HashSet<>();
            for (SegmentCommitInfo segment : infos)
                names.add(segment.info.name);
            ((CachedCounter) counter).counts.keySet().retainAll(names);
        }
    }

    @Override
    public int numDeletesToMerge(SegmentCommitInfo segment, int deletes, IOSupplier<CodecReader> reader)
    throws IOException
    {
        // a segment whose tombstones have all been removed has no soft delete left, and is counted for the purge
        if (deletes == 0)
            return 0;
        return deletes - counter.count(segment, deletes, reader).kept;
    }

    /**
     * Lucene prorates the bytes of a segment by its documents. A tombstone is much smaller than a document, so the
     * removed ones are left out of the proportion: a merge of segments that held many of them would otherwise be
     * larger than its estimate, and than the largest size. It stays a proration, not a bound: documents of other
     * sizes than the average, and files that do not grow with the documents, make a merge larger or smaller.
     *
     * @return the bytes that a merge of the segment is expected to write
     */
    private long liveBytes(SegmentCommitInfo segment, MergeContext context) throws IOException
    {
        long bytes = segment.sizeInBytes();
        int deletes = context.numDeletesToMerge(segment);
        if (deletes == 0)
            return bytes;
        Tombstones tombstones = counter.last(segment);
        int documents = segment.info.maxDoc() - (tombstones == null ? 0 : tombstones.removed);
        return documents <= 0 ? 0 : (long) (bytes * ((double) (segment.info.maxDoc() - deletes) / documents));
    }

    /**
     * {@link #liveBytes}, and at least {@link #MIN_DOCUMENT_BYTES} per document that a merge writes: the size of the
     * segment for the tiers, and what a merge of it reserves.
     */
    @Override
    protected long size(SegmentCommitInfo segment, MergeContext context) throws IOException
    {
        long documents = segment.info.maxDoc() - context.numDeletesToMerge(segment);
        return Math.max(liveBytes(segment, context), documents * MIN_DOCUMENT_BYTES);
    }

    /**
     * @return the bytes that the removed tombstones of the segment take, estimated: its average bytes per document, at
     * most {@link #TOMBSTONE_BYTES}, for each. The other deletes are left to the tiers.
     */
    private static long removedTombstoneBytes(SegmentCommitInfo segment, Tombstones tombstones) throws IOException
    {
        long bytes = segment.sizeInBytes();
        long tombstoneBytes = Math.min(bytes / Math.max(1, segment.info.maxDoc()), TOMBSTONE_BYTES);
        return Math.min(bytes, tombstones.removed * tombstoneBytes);
    }

    @Override
    public boolean keepFullyDeletedSegment(IOSupplier<CodecReader> reader) throws IOException
    {
        CodecReader read = reader.get();
        return Positions.read(read).count(hardLiveOf(read)).kept > 0;
    }

    /**
     * @param sizes the sizes of the segments, as the policy counts them
     * @return the small segments beyond those that the tiers allow for their bytes, and their bytes, the smallest
     * ones counted: none when the shard is fully merged, whatever the size of its flushes. A small segment is one that
     * a merge can still reduce, at most half of the largest size.
     */
    static long[] backlog(long[] sizes, long maxSegmentBytes)
    {
        long half = maxSegmentBytes / 2;
        List<Long> small = new ArrayList<>();
        long minimum = Long.MAX_VALUE;
        long smallBytes = 0;
        for (long size : sizes)
        {
            minimum = Math.min(minimum, size);
            if (size <= half)
            {
                small.add(size);
                smallBytes += size;
            }
        }
        long excess = small.size() - allowedSegments(smallBytes, minimum, maxSegmentBytes);
        if (excess <= 0)
            return new long[]{ 0, 0 };
        small.sort(null);
        long excessBytes = 0;
        for (int i = 0; i < excess; i++)
            excessBytes += small.get(i);
        return new long[]{ excess, excessBytes };
    }

    /**
     * The segments that the tiered policy allows for so many bytes, as it computes them.
     */
    private static long allowedSegments(long bytes, long minimum, long maxSegmentBytes)
    {
        long mergeFactor = (long) Math.min(MAX_MERGE_AT_ONCE, SEGMENTS_PER_TIER);
        long levelSize = Math.max(minimum, (long) (FLOOR_SEGMENT_MB * (1 << 20)));
        long bytesLeft = bytes;
        double allowed = 0;
        while (true)
        {
            double atLevel = bytesLeft / (double) levelSize;
            if (atLevel < SEGMENTS_PER_TIER || levelSize == maxSegmentBytes)
            {
                allowed += Math.ceil(atLevel);
                break;
            }
            allowed += SEGMENTS_PER_TIER;
            bytesLeft -= SEGMENTS_PER_TIER * levelSize;
            levelSize = Math.min(maxSegmentBytes, levelSize * mergeFactor);
        }
        return (long) Math.max(allowed, SEGMENTS_PER_TIER);
    }

    @Override
    public MergeSpecification findMerges(MergeTrigger trigger, SegmentInfos infos, MergeContext context)
    throws IOException
    {
        readSettings(infos);
        MergeSpecification found = super.findMerges(trigger, infos, context);
        Set<SegmentCommitInfo> merging = new HashSet<>(context.getMergingSegments());
        for (SegmentCommitInfo segment : merging)
        {
            if (segment.info.name.equals(purged))
                return found;
        }
        if (found != null)
        {
            for (OneMerge merge : found.merges)
                merging.addAll(merge.segments);
        }
        long threshold = settings.purgeMergeThresholdPercent();
        SegmentCommitInfo chosen = null;
        double chosenShare = 0;
        for (SegmentCommitInfo segment : infos)
        {
            if (merging.contains(segment) || context.numDeletedDocs(segment) == 0)
                continue;
            // counts its tombstones, unless they are counted already
            context.numDeletesToMerge(segment);
            Tombstones tombstones = counter.last(segment);
            long bytes = segment.sizeInBytes();
            if (tombstones == null || tombstones.removed == 0 || bytes == 0)
                continue;
            double share = (double) removedTombstoneBytes(segment, tombstones) / bytes;
            if (share * 100 > threshold && share > chosenShare)
            {
                chosen = segment;
                chosenShare = share;
            }
        }
        if (chosen == null)
            return found;
        purged = chosen.info.name;
        if (found == null)
            found = new MergeSpecification();
        found.add(new OneMerge(List.of(chosen)));
        return found;
    }

    @Override
    public MergeSpecification findForcedDeletesMerges(SegmentInfos infos, MergeContext context) throws IOException
    {
        readSettings(infos);
        return super.findForcedDeletesMerges(infos, context);
    }
}
