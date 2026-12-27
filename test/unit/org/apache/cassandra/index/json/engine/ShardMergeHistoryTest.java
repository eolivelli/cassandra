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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.index.json.engine.ShardEngine.Factory;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.SegmentCommitInfo;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.index.SegmentReader;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FSDirectory;
import org.apache.lucene.util.Bits;

import static org.apache.cassandra.index.json.engine.QueryDescription.longRange;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Histories of writes on a shard at a small scale, with the merges that the policy asks for after each refresh: the
 * invariants of the policy hold on the segments that Lucene writes, and the tombstones within their retention survive
 * the merges.
 */
public class ShardMergeHistoryTest
{
    private static final Logger logger = LoggerFactory.getLogger(ShardMergeHistoryTest.class);

    private static final int DOCUMENT_BYTES = 1000;
    private static final int WRITES_PER_REFRESH = 64;
    private static final long LIVE_BYTES = 10L << 20;
    private static final int PURGE_THRESHOLD_PERCENT = 10;
    /** In refreshes. */
    private static final int RETENTION = 100;
    private static final int PURGE_INTERVAL = 20;

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    enum History
    {
        INSERTS(0, 0), UPDATES(50, 0), DELETES(0, 33);

        final int updatePercent;
        final int deletePercent;

        History(int updatePercent, int deletePercent)
        {
            this.updatePercent = updatePercent;
            this.deletePercent = deletePercent;
        }
    }

    /** Lets every merge start, and adds up what they wrote. */
    private static class Guard implements MergeGuard
    {
        long writtenBytes;
        int merges;

        @Override
        public boolean tryStart(MergeTask task)
        {
            return true;
        }

        @Override
        public synchronized void ended(MergeTask task)
        {
            writtenBytes += task.writtenBytes();
            merges++;
        }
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
                return 20;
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

    private static FieldValue payload(Random random)
    {
        byte[] bytes = new byte[DOCUMENT_BYTES];
        random.nextBytes(bytes);
        return FieldValue.ofBytes(ShardEngineTester.ANY, Bytes.wrap(bytes));
    }

    static void run(History history, long maxSegmentBytes, Path directory) throws IOException, InterruptedException
    {
        Guard guard = new Guard();
        MergeExecutor executor = new InMemoryMergeExecutor(guard);
        Factory factory = new LuceneShards(settings(maxSegmentBytes), path -> {}, executor);
        Random random = new Random(history.ordinal() * 31 + maxSegmentBytes);
        List<Long> live = new ArrayList<>();
        // the tombstones not purged yet, by token, with the refresh that wrote them
        Map<Long, Integer> tombstones = new HashMap<>();
        long written = 0;
        long next = 0;
        int refreshes = 0;
        try (ShardEngine engine = factory.create(directory, ShardEngineTester.data("created"), ShardRole.SERVING))
        {
            while (live.size() * (long) DOCUMENT_BYTES < LIVE_BYTES)
            {
                List<DocumentUpdate> updates = new ArrayList<>();
                for (int i = 0; i < WRITES_PER_REFRESH; i++)
                {
                    int choice = random.nextInt(100);
                    String version = "v" + written++;
                    if (!live.isEmpty() && choice < history.updatePercent + history.deletePercent)
                    {
                        int index = random.nextInt(live.size());
                        long token = live.get(index);
                        if (choice < history.updatePercent)
                        {
                            updates.add(ShardEngineTester.replace(token, ShardEngineTester.version(version),
                                                                  payload(random)));
                            continue;
                        }
                        live.set(index, live.get(live.size() - 1));
                        live.remove(live.size() - 1);
                        tombstones.put(token, refreshes);
                        updates.add(ShardEngineTester.tombstone(token, ShardEngineTester.version(version),
                                                                FieldValue.ofLong(ShardEngineTester.EXPIRATION,
                                                                                  refreshes)));
                        continue;
                    }
                    long token = next++;
                    updates.add(ShardEngineTester.replace(token, ShardEngineTester.version(version), payload(random)));
                    live.add(token);
                }
                assertThat(engine.apply(updates).rejections()).isEmpty();
                engine.refresh();
                refreshes++;
                if (refreshes % PURGE_INTERVAL == 0)
                {
                    long before = refreshes - RETENTION;
                    if (before >= 0)
                    {
                        engine.deleteMatching(longRange(ShardEngineTester.EXPIRATION, 0, before));
                        engine.refresh();
                        tombstones.values().removeIf(refresh -> refresh <= before);
                    }
                }
                engine.maybeMerge();
                if (refreshes % PURGE_INTERVAL == 0)
                {
                    engine.refresh();
                    engine.commit(() -> ShardEngineTester.data("checked"));
                    assertInvariants(directory, maxSegmentBytes, history, refreshes);
                    assertTokens(engine, live, tombstones);
                }
            }
            engine.refresh();
            engine.maybeMerge();
            engine.refresh();
            engine.commit(() -> ShardEngineTester.data("last"));
            Stats stats = assertInvariants(directory, maxSegmentBytes, history, refreshes);
            assertTokens(engine, live, tombstones);
            List<Long> expected = new ArrayList<>(live);
            expected.sort(null);
            assertThat(ShardEngineTester.tokens(engine)).isEqualTo(expected);
            logger.info("{} with segments of {} MiB: {} merges, {} written by merges for {} of documents, {} segments, "
                        + "{} of them small, largest {}",
                        history, maxSegmentBytes >> 20, guard.merges, guard.writtenBytes,
                        written * DOCUMENT_BYTES, stats.segments, stats.small, stats.largest);
        }
        assertThat(executor.shutdown(1, TimeUnit.MINUTES)).isTrue();
    }

    private static void assertTokens(ShardEngine engine, List<Long> live, Map<Long, Integer> tombstones)
    throws IOException
    {
        List<Long> expected = new ArrayList<>(live);
        expected.addAll(tombstones.keySet());
        expected.sort(null);
        try (ShardReader reader = engine.acquireReader())
        {
            assertThat(ShardEngineTester.tokensWithTombstones(reader)).isEqualTo(expected);
        }
    }

    private static class Stats
    {
        int segments;
        int small;
        long largest;
    }

    private static Stats assertInvariants(Path path, long maxSegmentBytes, History history, int refreshes)
    throws IOException
    {
        Stats stats = new Stats();
        try (Directory directory = FSDirectory.open(path);
             DirectoryReader reader = DirectoryReader.open(directory))
        {
            SegmentInfos infos = SegmentInfos.readLatestCommit(directory);
            for (SegmentCommitInfo info : infos)
            {
                stats.segments++;
                long bytes = info.sizeInBytes();
                stats.largest = Math.max(stats.largest, bytes);
                assertThat(bytes).as("%s after %d refreshes", history, refreshes).isLessThanOrEqualTo(maxSegmentBytes);
                if (bytes < maxSegmentBytes / 2)
                    stats.small++;
            }
            for (LeafReaderContext leaf : reader.leaves())
            {
                // without the soft deletes, the live documents are those without a hard delete
                LeafReader segment = leaf.reader();
                Bits live = segment.getLiveDocs();
                NumericDocValues tombstones = segment.getNumericDocValues(LuceneDocuments.TOMBSTONE);
                int removed = 0;
                if (live != null && tombstones != null)
                {
                    for (int document = tombstones.nextDoc();
                         document != DocIdSetIterator.NO_MORE_DOCS;
                         document = tombstones.nextDoc())
                    {
                        if (!live.get(document))
                            removed++;
                    }
                }
                // the bytes of the removed tombstones, as the merge policy estimates them
                long bytes = ((SegmentReader) segment).getSegmentInfo().sizeInBytes();
                long tombstoneBytes = Math.min(bytes / segment.maxDoc(), ShardMergePolicy.TOMBSTONE_BYTES);
                assertThat(Math.min(bytes, removed * tombstoneBytes) * 100).as("%s after %d refreshes", history,
                                                                               refreshes)
                                                                           .isLessThanOrEqualTo(PURGE_THRESHOLD_PERCENT
                                                                                                * bytes);
            }
        }
        return stats;
    }

    @Test
    public void testInserts() throws IOException, InterruptedException
    {
        run(History.INSERTS, 1 << 20, folder.newFolder().toPath());
    }

    @Test
    public void testUpdates() throws IOException, InterruptedException
    {
        run(History.UPDATES, 1 << 20, folder.newFolder().toPath());
    }

    @Test
    public void testDeletes() throws IOException, InterruptedException
    {
        run(History.DELETES, 1 << 20, folder.newFolder().toPath());
    }
}
