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
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.lucene.codecs.Codec;
import org.apache.lucene.index.CodecReader;
import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.MergeTrigger;
import org.apache.lucene.index.SegmentCommitInfo;
import org.apache.lucene.index.SegmentInfo;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FilterDirectory;
import org.apache.lucene.util.IOSupplier;
import org.apache.lucene.util.InfoStream;
import org.apache.lucene.util.StringHelper;
import org.apache.lucene.util.Version;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The merge policy alone, on segments that exist only as sizes and counts, over long histories of writes at the sizes
 * of a real shard. Every merge the policy asks for is done at once, as by a node that keeps up.
 * <p>
 * A unit of the model is a block of {@link #DOCUMENTS_PER_BLOCK} documents of a key range written, replaced or
 * deleted together: 1 MiB of documents, or {@link #TOMBSTONE_BLOCK_BYTES} of tombstones.
 */
public class ShardMergePolicySimulationTest
{
    private static final Logger logger = LoggerFactory.getLogger(ShardMergePolicySimulationTest.class);

    private static final int DOCUMENTS_PER_BLOCK = 1024;
    private static final long BLOCK_BYTES = 1 << 20;
    private static final long TOMBSTONE_BLOCK_BYTES = 64 << 10;
    private static final long TARGET_BYTES = 64L << 30;
    private static final int DELETES_PERCENT_ALLOWED = 20;
    private static final int PURGE_THRESHOLD_PERCENT = 10;
    /** In flushes. */
    private static final int RETENTION = 2000;
    private static final int PURGE_INTERVAL = 100;

    private enum History
    {
        INSERTS(0, 0, 0), UPDATES(50, 0, 0), DELETES(0, 33, 0),
        /** After the inserts, as a table of a constant size. */
        STEADY_UPDATES(100, 0, 5000),
        CHURN(50, 50, 5000);

        /** Of the blocks written, those that replace a live key and those that delete one. */
        final int updatePercent;
        final int deletePercent;
        /** The flushes after the shard has grown with inserts; none when it grows with this history. */
        final int steadyFlushes;

        History(int updatePercent, int deletePercent, int steadyFlushes)
        {
            this.updatePercent = updatePercent;
            this.deletePercent = deletePercent;
            this.steadyFlushes = steadyFlushes;
        }
    }

    private static final class Segment
    {
        final String name;
        int documents;
        int deadDocuments;
        int tombstones;
        int removedTombstones;

        Segment(String name)
        {
            this.name = name;
        }

        int maxDoc()
        {
            return (documents + tombstones) * DOCUMENTS_PER_BLOCK;
        }

        long bytes()
        {
            return documents * BLOCK_BYTES + tombstones * TOMBSTONE_BLOCK_BYTES;
        }

        int keptTombstones()
        {
            return tombstones - removedTombstones;
        }
    }

    /** A shard, its keys and the segments of their last versions. */
    private static final class Shard
    {
        final long maxSegmentBytes;
        /** What a refresh writes: a new segment. */
        final int flushBlocks;
        final Random random;
        final ShardMergePolicy policy;
        final Map<String, Segment> segments = new HashMap<>();
        /** By key: the segment of its last version, through the merges, or -1 when it has none. */
        final List<Integer> keys = new ArrayList<>();
        final List<Boolean> deleted = new ArrayList<>();
        /** The keys that hold a document. */
        final List<Integer> liveKeys = new ArrayList<>();
        final Map<Integer, Integer> liveIndex = new HashMap<>();
        /** The tombstones, as key and flush, in the order they were written. */
        final List<long[]> tombstones = new ArrayList<>();
        int purged;
        /** Segment ids: each merged one points to the segment that took it, as in a union-find. */
        final List<Integer> mergedInto = new ArrayList<>();
        final List<String> names = new ArrayList<>();
        long ingestedBytes;
        long mergedBytes;
        int flushes;
        int merges;
        int maxSmallSegments;
        int maxSegments;
        /** The write amplification of the history, or of its steady phase when it has one. */
        double amplification;

        Shard(long maxSegmentBytes, int flushBlocks, long seed)
        {
            this.maxSegmentBytes = maxSegmentBytes;
            this.flushBlocks = flushBlocks;
            this.random = new Random(seed);
            this.policy = new ShardMergePolicy(settings(maxSegmentBytes), new ShardMergePolicy.Counter()
            {
                @Override
                public ShardMergePolicy.Tombstones count(SegmentCommitInfo segment, int deletes,
                                                         IOSupplier<CodecReader> reader)
                {
                    return last(segment);
                }

                @Override
                public ShardMergePolicy.Tombstones last(SegmentCommitInfo segment)
                {
                    Segment counted = segments.get(segment.info.name);
                    return new ShardMergePolicy.Tombstones(counted.keptTombstones() * DOCUMENTS_PER_BLOCK,
                                                           counted.removedTombstones * DOCUMENTS_PER_BLOCK);
                }
            });
        }

        long liveBytes()
        {
            return liveKeys.size() * BLOCK_BYTES;
        }

        private int newSegment()
        {
            int id = mergedInto.size();
            mergedInto.add(id);
            String name = "_" + Integer.toString(id, Character.MAX_RADIX);
            names.add(name);
            segments.put(name, new Segment(name));
            return id;
        }

        private Segment segmentOf(int id)
        {
            int root = id;
            while (mergedInto.get(root) != root)
                root = mergedInto.get(root);
            while (mergedInto.get(id) != root)
            {
                int next = mergedInto.get(id);
                mergedInto.set(id, root);
                id = next;
            }
            return segments.get(names.get(root));
        }

        private int idOf(Segment segment)
        {
            return Integer.parseInt(segment.name.substring(1), Character.MAX_RADIX);
        }

        private void addLive(int key)
        {
            liveIndex.put(key, liveKeys.size());
            liveKeys.add(key);
        }

        private void removeLive(int key)
        {
            int index = liveIndex.remove(key);
            int last = liveKeys.remove(liveKeys.size() - 1);
            if (last != key)
            {
                liveKeys.set(index, last);
                liveIndex.put(last, index);
            }
        }

        /** Writes the blocks of one refresh, then purges and merges as the node would. */
        void flush(History history) throws IOException
        {
            int id = newSegment();
            Segment flushed = segments.get(names.get(id));
            for (int i = 0; i < flushBlocks; i++)
            {
                int choice = random.nextInt(100);
                if (!liveKeys.isEmpty() && choice < history.updatePercent)
                {
                    int key = liveKeys.get(random.nextInt(liveKeys.size()));
                    segmentOf(keys.get(key)).deadDocuments++;
                    keys.set(key, id);
                    flushed.documents++;
                }
                else if (!liveKeys.isEmpty() && choice < history.updatePercent + history.deletePercent)
                {
                    int key = liveKeys.get(random.nextInt(liveKeys.size()));
                    segmentOf(keys.get(key)).deadDocuments++;
                    removeLive(key);
                    keys.set(key, id);
                    deleted.set(key, true);
                    flushed.tombstones++;
                    tombstones.add(new long[]{ key, flushes });
                }
                else
                {
                    int key = keys.size();
                    keys.add(id);
                    deleted.add(false);
                    addLive(key);
                    flushed.documents++;
                }
            }
            ingestedBytes += flushed.bytes();
            flushes++;
            if (flushes % PURGE_INTERVAL == 0)
                purge();
            mergeAll();
        }

        /** Removes the tombstones past the retention, as the purge pass does. */
        private void purge()
        {
            while (purged < tombstones.size() && tombstones.get(purged)[1] <= flushes - RETENTION)
            {
                int key = (int) tombstones.get(purged)[0];
                segmentOf(keys.get(key)).removedTombstones++;
                keys.set(key, -1);
                purged++;
            }
        }

        /** Does every merge that the policy asks for, until it asks for none. */
        void mergeAll() throws IOException
        {
            while (true)
            {
                Map<SegmentCommitInfo, Segment> infos = new IdentityHashMap<>();
                SegmentInfos segmentInfos = segmentInfos(infos);
                MergePolicy.MergeContext context = context(infos);
                MergePolicy.MergeSpecification found = policy.findMerges(MergeTrigger.EXPLICIT, segmentInfos, context);
                if (found == null || found.merges.isEmpty())
                {
                    long[] sizes = new long[segmentInfos.size()];
                    for (int i = 0; i < sizes.length; i++)
                        sizes[i] = policy.size(segmentInfos.info(i), context);
                    // a fully merged shard has no backlog, whatever the size of its flushes
                    assertThat(ShardMergePolicy.backlog(sizes, maxSegmentBytes)[0]).as("backlog after %d flushes",
                                                                                         flushes)
                                                                                     .isZero();
                    maxSmallSegments = Math.max(maxSmallSegments, smallSegments());
                    maxSegments = Math.max(maxSegments, segments.size());
                    return;
                }
                for (MergePolicy.OneMerge merge : found.merges)
                {
                    List<Segment> merged = new ArrayList<>();
                    for (SegmentCommitInfo info : merge.segments)
                        merged.add(infos.get(info));
                    merge(merged);
                }
            }
        }

        private void merge(List<Segment> merged)
        {
            int id = newSegment();
            Segment into = segments.get(names.get(id));
            for (Segment segment : merged)
            {
                into.documents += segment.documents - segment.deadDocuments;
                into.tombstones += segment.keptTombstones();
                mergedInto.set(idOf(segment), id);
                segments.remove(segment.name);
            }
            merges++;
            if (into.maxDoc() == 0)
                segments.remove(into.name);
            else
                mergedBytes += into.bytes();
        }

        private SegmentInfos segmentInfos(Map<SegmentCommitInfo, Segment> infos) throws IOException
        {
            SegmentInfos segmentInfos = new SegmentInfos(Version.LATEST.major);
            List<Segment> ordered = new ArrayList<>(segments.values());
            ordered.sort((a, b) -> Integer.compare(idOf(a), idOf(b)));
            for (Segment segment : ordered)
            {
                SegmentInfo info = new SegmentInfo(sizes(segment), Version.LATEST, Version.LATEST, segment.name,
                                                   segment.maxDoc(), false, Codec.forName("Lucene95"),
                                                   Collections.emptyMap(), StringHelper.randomId(),
                                                   Collections.emptyMap(), null);
                info.setFiles(Collections.singleton(segment.name + ".dat"));
                int hard = (segment.deadDocuments + segment.removedTombstones) * DOCUMENTS_PER_BLOCK;
                int soft = segment.keptTombstones() * DOCUMENTS_PER_BLOCK;
                SegmentCommitInfo commitInfo = new SegmentCommitInfo(info, hard, soft, hard > 0 ? 1 : -1, -1, -1,
                                                                     StringHelper.randomId());
                infos.put(commitInfo, segment);
                segmentInfos.add(commitInfo);
            }
            return segmentInfos;
        }

        private MergePolicy.MergeContext context(Map<SegmentCommitInfo, Segment> infos)
        {
            return new MergePolicy.MergeContext()
            {
                @Override
                public int numDeletesToMerge(SegmentCommitInfo info) throws IOException
                {
                    return policy.numDeletesToMerge(info, numDeletedDocs(info), () -> {
                        throw new AssertionError("Counted by the model");
                    });
                }

                @Override
                public int numDeletedDocs(SegmentCommitInfo info)
                {
                    return info.getDelCount() + info.getSoftDelCount();
                }

                @Override
                public InfoStream getInfoStream()
                {
                    return InfoStream.NO_OUTPUT;
                }

                @Override
                public Set<SegmentCommitInfo> getMergingSegments()
                {
                    return Collections.emptySet();
                }
            };
        }

        int smallSegments()
        {
            int count = 0;
            for (Segment segment : segments.values())
            {
                if (segment.bytes() < maxSegmentBytes / 2)
                    count++;
            }
            return count;
        }

        void assertInvariants()
        {
            for (Segment segment : segments.values())
            {
                assertThat(segment.bytes()).as(segment.name).isLessThanOrEqualTo(maxSegmentBytes);
                // the bytes of the removed tombstones, as the policy estimates them
                long bytes = segment.bytes();
                long removed = (long) segment.removedTombstones * DOCUMENTS_PER_BLOCK;
                long tombstoneBytes = Math.min(bytes / segment.maxDoc(), ShardMergePolicy.TOMBSTONE_BYTES);
                assertThat(Math.min(bytes, removed * tombstoneBytes) * 100).as(segment.name)
                                                                           .isLessThanOrEqualTo(PURGE_THRESHOLD_PERCENT
                                                                                                * bytes);
            }
        }
    }

    /** A directory whose files have the sizes of the segments of the model. */
    private static Directory sizes(Segment segment)
    {
        return new FilterDirectory(new ByteBuffersDirectory())
        {
            @Override
            public long fileLength(String name)
            {
                return name.equals(segment.name + ".dat") ? segment.bytes() : 0;
            }
        };
    }

    private static EngineSettings settings(long maxSegmentBytes)
    {
        return new EngineSettings()
        {
            @Override
            public String tableName()
            {
                return "keyspace.table";
            }

            @Override
            public long maxSegmentBytes()
            {
                return maxSegmentBytes;
            }

            @Override
            public int deletesPercentAllowed()
            {
                return DELETES_PERCENT_ALLOWED;
            }

            @Override
            public int purgeMergeThresholdPercent()
            {
                return PURGE_THRESHOLD_PERCENT;
            }

            @Override
            public long maxBufferedBytes()
            {
                return 64L << 20;
            }

            @Override
            public long maxReadBytes()
            {
                return 64L << 20;
            }

            @Override
            public void readInReducedMode()
            {
            }

            @Override
            public long maxPatternTerms()
            {
                return 10_000_000;
            }

            @Override
            public void patternTermsRead(long terms)
            {
            }
        };
    }

    /**
     * Writes until the live documents reach 2.5 times the target, then for the flushes of a steady history, and checks
     * the policy at every step.
     */
    private static Shard simulate(History history, long maxSegmentBytes, int flushBlocks) throws IOException
    {
        Shard shard = new Shard(maxSegmentBytes, flushBlocks, history.ordinal());
        History growth = history.steadyFlushes == 0 ? history : History.INSERTS;
        long end = TARGET_BYTES * 5 / 2;
        while (shard.liveBytes() < end)
        {
            shard.flush(growth);
            shard.assertInvariants();
            assertThat(shard.flushes).isLessThan(1_000_000);
        }
        long ingested = 0;
        long merged = 0;
        if (history.steadyFlushes > 0)
        {
            ingested = shard.ingestedBytes;
            merged = shard.mergedBytes;
            for (int i = 0; i < history.steadyFlushes; i++)
            {
                shard.flush(history);
                shard.assertInvariants();
            }
        }
        shard.mergeAll();
        shard.assertInvariants();
        shard.amplification = amplification(shard, ingested, merged);
        logger.info("{} with segments of {} GiB, flushes of {} MiB: {} merges, write amplification {}, {} segments, "
                    + "{} of them small; at most {} segments and {} small",
                    history, maxSegmentBytes >> 30, flushBlocks, shard.merges,
                    String.format("%.2f", shard.amplification),
                    shard.segments.size(), shard.smallSegments(), shard.maxSegments, shard.maxSmallSegments);
        return shard;
    }

    /**
     * @return the bytes written by merges over those written by flushes, since the given ones
     */
    private static double amplification(Shard shard, long ingestedBefore, long mergedBefore)
    {
        return (double) (shard.mergedBytes - mergedBefore) / (shard.ingestedBytes - ingestedBefore);
    }

    private static void testHistory(History history, int flushBlocks, double maxAmplification, long... maxSizes)
    throws IOException
    {
        for (long maxSegmentBytes : maxSizes)
        {
            Shard shard = simulate(history, maxSegmentBytes, flushBlocks);
            assertThat(shard.amplification).as("write amplification").isLessThanOrEqualTo(maxAmplification);
        }
    }

    @Test
    public void testInserts() throws IOException
    {
        testHistory(History.INSERTS, 16, 4, 1L << 30, 5L << 30);
    }

    @Test
    public void testInsertsWithSmallFlushes() throws IOException
    {
        testHistory(History.INSERTS, 2, 5, 1L << 30, 5L << 30);
    }

    @Test
    public void testUpdates() throws IOException
    {
        testHistory(History.UPDATES, 16, 9, 1L << 30, 5L << 30);
    }

    @Test
    public void testDeletes() throws IOException
    {
        testHistory(History.DELETES, 16, 9, 1L << 30, 5L << 30);
    }

    @Test
    public void testSteadyUpdates() throws IOException
    {
        testHistory(History.STEADY_UPDATES, 16, 5, 5L << 30);
    }

    @Test
    public void testChurn() throws IOException
    {
        testHistory(History.CHURN, 16, 7, 5L << 30);
    }
}
