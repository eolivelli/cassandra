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
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.OptionalLong;
import java.util.Properties;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import java.util.stream.Stream;

import com.google.common.util.concurrent.Uninterruptibles;

import org.apache.cassandra.index.json.fault.FileDamage;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.lucene.codecs.Codec;
import org.apache.lucene.document.BinaryDocValuesField;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.SegmentCommitInfo;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FSDirectory;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.InfoStream;
import org.apache.lucene.util.RamUsageEstimator;

import org.junit.Test;

import org.assertj.core.api.ThrowableAssert;

import static org.apache.cassandra.index.json.engine.QueryDescription.everyDocument;
import static org.apache.cassandra.index.json.engine.QueryDescription.longRange;
import static org.apache.cassandra.index.json.engine.QueryDescription.or;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

public class LuceneShardEngineTest extends ShardEngineTester
{
    @Override
    protected MergeExecutor createMergeExecutor(MergeGuard guard)
    {
        return new InMemoryMergeExecutor(guard);
    }

    @Override
    protected ShardEngine.Factory createFactory(EngineSettings settings, IoListener listener, MergeExecutor merges)
    throws IOException
    {
        this.settings = settings;
        return new LuceneShards(settings, listener, merges);
    }

    private EngineSettings settings;

    private SegmentInfos committedSegments(String name) throws IOException
    {
        try (Directory lucene = FSDirectory.open(directory(name)))
        {
            return SegmentInfos.readLatestCommit(lucene);
        }
    }

    private void assertSegments(String name, int count) throws IOException
    {
        Sort byToken = new Sort(new SortField(FieldDescription.TOKEN.name(), SortField.Type.LONG));
        SegmentInfos segments = committedSegments(name);
        assertThat(segments.size()).isEqualTo(count);
        for (SegmentCommitInfo segment : segments)
        {
            assertThat(segment.info.getUseCompoundFile()).isFalse();
            assertThat(segment.info.getIndexSort()).isEqualTo(byToken);
            assertThat(segment.files()).noneMatch(file -> file.endsWith(".cfs") || file.endsWith(".cfe"));
        }
    }

    @Test
    public void testSegmentsAreSortedAndNotCompound() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(3), replace(1), tombstone(2));
        engine.commit(() -> data("first"));
        assertSegments("shard", 1);
        apply(engine, replace(2), replace(0), DocumentUpdate.remove(key(1)));
        engine.commit(() -> data("second"));
        assertSegments("shard", 2);
        // the first segment holds two deletes to merge in three documents: the replaced tombstone is one

        ShardEngine part = engine.split(List.of(new ShardEngine.Part(directory("part"), TokenIntervals.of(0, 2),
                                                                     data("part")))).get(0);
        part.close();
        // the first segment holds nothing in the part: a removed document and a replaced tombstone
        assertSegments("part", 1);

        engine.expungeDeletes(() -> false);
        engine.commit(() -> data("third"));
        engine.close();
        assertSegments("shard", 1);
        assertThat(committedSegments("shard").info(0).info.getDiagnostics().get(IndexWriter.SOURCE))
        .isEqualTo(IndexWriter.SOURCE_MERGE);

        ShardEngine other = create("other");
        other.addShards(List.of(directory("shard")));
        other.commit(() -> data("added"));
        assertSegments("other", 1);
    }

    @Test(timeout = 60_000)
    public void testSegmentWithRemovedTombstonesAboveTheThresholdIsMerged() throws Exception
    {
        int count = 200;
        ShardEngine engine = create("shard");
        List<DocumentUpdate> updates = new ArrayList<>();
        for (long token = 0; token < count; token++)
            updates.add(tombstone(token, FieldValue.ofLong(EXPIRATION, token)));
        assertThat(engine.apply(updates).rejections()).isEmpty();
        engine.refresh();
        // a removed tombstone gives back its share of the bytes of the segment, at most the bytes of a tombstone
        long bytes = engine.statistics().diskBytes();
        long tombstoneBytes = Math.min(bytes / count, ShardMergePolicy.TOMBSTONE_BYTES);
        int highest = (int) (bytes * PURGE_MERGE_THRESHOLD_PERCENT / 100 / tombstoneBytes);
        // below what the tiered policy merges by itself
        assertThat(highest + 1).isBetween(2, count * DELETES_PERCENT_ALLOWED / 100);

        // not above the threshold, and the tombstones that are kept are not deletes to merge
        engine.deleteMatching(longRange(EXPIRATION, 0, highest - 1));
        mergeAndRefresh(engine);
        assertThat(engine.statistics().segments()).isEqualTo(1);
        assertThat(engine.statistics().removedDocuments()).isEqualTo(highest);

        engine.deleteMatching(longRange(EXPIRATION, highest, highest));
        mergeAndRefresh(engine);
        assertThat(engine.statistics().segments()).isEqualTo(1);
        assertThat(engine.statistics().removedDocuments()).isZero();
        assertThat(engine.statistics().heldDocuments()).isEqualTo(count - highest - 1);
        try (ShardReader reader = engine.acquireReader())
        {
            assertThat(tokensWithTombstones(reader)).hasSize(count - highest - 1).startsWith(highest + 1L);
        }
    }

    @Test(timeout = 60_000)
    public void testRemovedTombstonesAreWeighedByTheirBytes() throws Exception
    {
        ShardEngine engine = create("shard");
        Random random = new Random(0);
        List<DocumentUpdate> updates = new ArrayList<>();
        for (long token = 0; token < 100; token++)
        {
            if (token < 20)
            {
                updates.add(tombstone(token, FieldValue.ofLong(EXPIRATION, token)));
                continue;
            }
            byte[] payload = new byte[2000];
            random.nextBytes(payload);
            updates.add(replace(token, FieldValue.ofBytes(ANY, Bytes.wrap(payload))));
        }
        assertThat(engine.apply(updates).rejections()).isEmpty();
        engine.refresh();

        // 15% of the documents, but a small share of the bytes, and below the deletes that the tiered policy allows
        engine.deleteMatching(longRange(EXPIRATION, 0, 14));
        mergeAndRefresh(engine);
        assertThat(engine.statistics().segments()).isEqualTo(1);
        assertThat(engine.statistics().removedDocuments()).isEqualTo(15);
    }

    @Test(timeout = 60_000)
    public void testTombstoneHardDeletedLaterIsCounted() throws Exception
    {
        // no merge takes the segment away
        guard.decision = task -> false;
        ShardEngine engine = create("shard");
        apply(engine, tombstone(1, FieldValue.ofLong(EXPIRATION, 1)), tombstone(2, FieldValue.ofLong(EXPIRATION, 2)),
              replace(3));
        engine.refresh();
        IndexWriter writer = writer(engine);
        SegmentCommitInfo segment = writerSegments(writer).info(0);
        assertThat(writer.numDeletedDocs(segment)).isEqualTo(2);
        assertThat(writer.numDeletesToMerge(segment)).isZero();

        // the soft delete becomes a hard one too: the number of deletes does not change, the set of hard deletes does
        engine.deleteMatching(longRange(EXPIRATION, 1, 1));
        engine.refresh();
        assertThat(writerSegments(writer).info(0)).isSameAs(segment);
        assertThat(writer.numDeletedDocs(segment)).isEqualTo(2);
        // Lucene copies the hard deletes that a reader has before it changes them, which the count kept relies on
        assertThat(writer.numDeletesToMerge(segment)).isEqualTo(1);
    }

    @Test(timeout = 60_000)
    public void testHeapOfTheTombstonePositionsIsCounted() throws Exception
    {
        guard.decision = task -> false;
        ShardEngine engine = create("shard");
        int count = 3200;
        // an array while it takes less than a bit per document, a bitset beyond
        assertPositionsBytes(engine, count, 10, RamUsageEstimator.sizeOf(new int[10]));
        assertPositionsBytes(engine, count, count / Integer.SIZE + 1, new FixedBitSet(count).ramBytesUsed());
    }

    /**
     * Adds a segment of so many documents and tombstones, and checks the heap counted for the tombstones it adds.
     */
    private static void assertPositionsBytes(ShardEngine engine, int count, int tombstones, long expected)
    throws IOException
    {
        long before = engine.statistics().liveDocsBytes();
        long first = engine.statistics().heldDocuments();
        List<DocumentUpdate> updates = new ArrayList<>();
        for (long token = first; token < first + count; token++)
        {
            boolean isTombstone = token < first + tombstones;
            updates.add(isTombstone ? tombstone(token, FieldValue.ofLong(EXPIRATION, 1)) : replace(token));
        }
        assertThat(engine.apply(updates).rejections()).isEmpty();
        engine.refresh();
        engine.maybeMerge();
        // the live documents of the new segment, without its tombstones, and the positions of the tombstones
        long liveDocuments = FixedBitSet.bits2words(count) * (long) Long.BYTES;
        assertThat(engine.statistics().liveDocsBytes() - before).isEqualTo(liveDocuments + expected);
    }

    @Test(timeout = 120_000)
    public void testOpenedShardMergesWithoutAWrite() throws Exception
    {
        int count = 120;
        guard.decision = task -> false;
        ShardEngine engine = create("shard");
        for (long token = 0; token < count; token++)
        {
            apply(engine, replace(token));
            engine.refresh();
        }
        engine.commit(() -> data("many segments"));
        engine.close();
        assertSegments("shard", count);

        // more than one round of merges: each merge that ends looks for the next ones
        guard.decision = task -> true;
        ShardEngine opened = open("shard");
        awaitMerges(opened);
        // the segments of the writer, before a refresh could look for merges
        assertThat(opened.statistics().backlogSegments()).isZero();
        assertThat(opened.statistics().segments()).isLessThanOrEqualTo((int) ShardMergePolicy.SEGMENTS_PER_TIER);
        opened.refresh();
        assertThat(tokens(opened)).hasSize(count);
    }

    @Test(timeout = 60_000)
    public void testRemovedTombstonesOfEverySegmentArePurged() throws Exception
    {
        int segments = 5;
        int count = 200;
        ShardEngine engine = create("shard");
        for (int segment = 0; segment < segments; segment++)
        {
            List<DocumentUpdate> updates = new ArrayList<>();
            for (long expiration = 0; expiration < count; expiration++)
                updates.add(tombstone(segment * count + expiration, FieldValue.ofLong(EXPIRATION, expiration)));
            assertThat(engine.apply(updates).rejections()).isEmpty();
            engine.refresh();
        }
        assertThat(engine.statistics().segments()).isEqualTo(segments);
        // above the threshold of the purge in every segment, below the deletes that the tiers allow in the shard
        long bytes = engine.statistics().diskBytes() / segments;
        long tombstoneBytes = Math.min(bytes / count, ShardMergePolicy.TOMBSTONE_BYTES);
        int removed = (int) (bytes * PURGE_MERGE_THRESHOLD_PERCENT / 100 / tombstoneBytes) + 3;
        assertThat(removed * segments).isLessThanOrEqualTo(segments * count * DELETES_PERCENT_ALLOWED / 100);

        // one purge merge at a time; each one that ends looks for the next
        engine.deleteMatching(longRange(EXPIRATION, 0, removed - 1));
        engine.refresh();
        engine.maybeMerge();
        awaitMerges(engine);
        engine.refresh();
        assertThat(engine.statistics().removedDocuments()).isZero();
        assertThat(engine.statistics().heldDocuments()).isEqualTo((long) segments * (count - removed));
    }

    private static SegmentInfos writerSegments(IndexWriter writer) throws ReflectiveOperationException
    {
        Field infos = IndexWriter.class.getDeclaredField("segmentInfos");
        infos.setAccessible(true);
        return (SegmentInfos) infos.get(writer);
    }

    private static void mergeAndRefresh(ShardEngine engine) throws IOException
    {
        engine.refresh();
        engine.maybeMerge();
        awaitMerges(engine);
        engine.refresh();
    }

    @Test
    public void testAddedAndSplitShardsShareTheirFiles() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1), replace(2));
        engine.commit(() -> data("first"));
        engine.split(List.of(new ShardEngine.Part(directory("part"), TokenIntervals.of(1, 1), data("part"))))
              .get(0).close();
        Object postings = fileKey("shard", ".tim");
        assertThat(fileKey("part", ".tim")).isEqualTo(postings);
        engine.close();

        ShardEngine other = create("other");
        other.addShards(List.of(directory("shard")));
        assertThat(fileKey("other", ".tim")).isEqualTo(postings);
    }

    private Object fileKey(String name, String suffix) throws IOException
    {
        try (Stream<Path> files = Files.list(directory(name)))
        {
            Path file = files.filter(path -> path.toString().endsWith(suffix)).findFirst().get();
            return Files.readAttributes(file, "unix:ino").get("ino");
        }
    }

    @Test
    public void testProcessWideStateIsNotChanged() throws Exception
    {
        Properties properties = (Properties) System.getProperties().clone();
        Object queryCache = IndexSearcher.getDefaultQueryCache();
        Object cachingPolicy = IndexSearcher.getDefaultQueryCachingPolicy();
        Object similarity = IndexSearcher.getDefaultSimilarity();
        int maxClauses = IndexSearcher.getMaxClauseCount();
        Codec codec = Codec.getDefault();
        InfoStream infoStream = InfoStream.getDefault();

        testSegmentsAreSortedAndNotCompound();

        assertThat(System.getProperties()).isEqualTo(properties);
        assertThat(IndexSearcher.getDefaultQueryCache()).isSameAs(queryCache);
        assertThat(IndexSearcher.getDefaultQueryCachingPolicy()).isSameAs(cachingPolicy);
        assertThat(IndexSearcher.getDefaultSimilarity()).isSameAs(similarity);
        assertThat(IndexSearcher.getMaxClauseCount()).isEqualTo(maxClauses);
        assertThat(Codec.getDefault()).isSameAs(codec);
        assertThat(InfoStream.getDefault()).isSameAs(infoStream);
    }

    @Test
    public void testFullShardFails() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1));
        engine.commit(() -> data("first"));
        PinnedCommit commit = engine.pinLastCommit();
        setHeldDocuments(engine, IndexWriter.MAX_DOCS - 1);
        apply(engine, replace(2));
        // an update that is rejected for its content is not one that does not fit
        FieldValue longTerm = FieldValue.ofBytes(ANY, Bytes.wrap(new byte[InMemoryShardEngine.MAX_TERM_LENGTH + 1]));
        assertThat(engine.apply(List.of(replace(4, longTerm))).rejections()).hasSize(1);
        assertThat(engine.failure()).isNull();
        assertThat(engine.statistics().heldDocuments()).isEqualTo(engine.statistics().documentLimit());
        assertThatThrownBy(() -> engine.apply(List.of(replace(3)))).isInstanceOf(EngineFailedException.class);
        EngineFailedException failure = engine.failure();
        assertThat(failure.reason()).isEqualTo(EngineFailedException.Reason.FAILED);

        // damage that is found later is told, and does not hide why the engine has failed
        Path file = commit.files().iterator().next();
        byte[] content = Files.readAllBytes(file);
        Files.write(file, new byte[content.length]);
        assertThatThrownBy(() -> commit.verify(() -> false))
        .isInstanceOfSatisfying(EngineFailedException.class,
                                damage -> assertThat(damage.reason())
                                          .isEqualTo(EngineFailedException.Reason.CORRUPT));
        assertThat(engine.failure()).isSameAs(failure);
        Files.write(file, content);
        commit.close();
        setHeldDocuments(engine, 2);
        engine.close();
        assertThat(committedTokens("shard")).containsExactly(1L);
    }

    private static FieldValue ofOtherType(String name)
    {
        return FieldValue.ofBytes(FieldDescription.of(name, FieldType.VERSION), bytes("x"));
    }

    private static void assertRejected(ShardEngine engine, DocumentUpdate... updates) throws IOException
    {
        assertThat(rejected(engine.apply(List.of(updates)))).containsExactly(updates);
        assertThat(engine.failure()).isNull();
    }

    @Test
    public void testFieldOfAnotherType() throws Exception
    {
        ShardEngine engine = create("shard");
        List<Long> applied = new ArrayList<>();
        for (long token = -20; token <= 20; token++)
        {
            apply(engine, replace(token, FieldValue.ofLong(EXPIRATION, token)));
            applied.add(token);
        }
        // the field is known before it is in a segment
        FieldValue otherType = ofOtherType(EXPIRATION.name());
        assertRejected(engine, replace(100, otherType), replace(1, otherType));
        engine.refresh();
        // nothing else is there to write
        assertRejected(engine, replace(100, otherType), replace(1, otherType));
        assertThat(engine.refresh()).isFalse();
        assertIntervals(engine, applied);
        assertNothingRemoved(engine, applied.size());
        engine.commit(() -> data("first"));
        engine.close();

        ShardEngine again = open("shard");
        assertRejected(again, replace(100, otherType), replace(1, otherType));
        assertThat(again.refresh()).isFalse();
        assertIntervals(again, applied);
        assertNothingRemoved(again, applied.size());
        again.commit(() -> data("second"));
        again.close();
        assertSegments("shard", 1);
        assertThat(committedTokens("shard")).isEqualTo(applied);
    }

    private static void assertNothingRemoved(ShardEngine engine, long documents)
    {
        assertThat(engine.statistics().heldDocuments()).isEqualTo(documents);
        assertThat(engine.statistics().removedDocuments()).isZero();
    }

    @Test
    public void testTypesThatTheShardKnows() throws Exception
    {
        ShardEngine other = create("other");
        apply(other, replace(9, FieldValue.ofLong(LONG, 1)));
        other.commit(() -> data("other"));
        other.close();

        ShardEngine engine = create("shard");
        // a document that is rejected does not decide on a type
        FieldValue longTerm = FieldValue.ofBytes(ANY, Bytes.wrap(new byte[InMemoryShardEngine.MAX_TERM_LENGTH + 1]));
        assertRejected(engine, replace(1, FieldValue.ofLong(LONG, 1), longTerm));
        apply(engine, replace(1, ofOtherType(LONG.name())));
        assertRejected(engine, replace(1, FieldValue.ofLong(LONG, 1)));

        engine.deleteAll();
        engine.addShards(List.of(directory("other")));
        assertRejected(engine, replace(1, ofOtherType(LONG.name())));
        apply(engine, replace(1, FieldValue.ofLong(LONG, 1)));
        engine.refresh();
        assertThat(tokens(engine)).containsExactly(1L, 9L);
        assertNothingRemoved(engine, 2);
    }

    @Test(timeout = 60_000)
    public void testTwoTypesOfANewFieldAtOnce() throws Exception
    {
        ShardEngine engine = create("shard");
        CyclicBarrier barrier = new CyclicBarrier(2);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        int rounds = 500;
        try
        {
            for (int round = 0; round < rounds; round++)
            {
                FieldDescription asLong = FieldDescription.of("new" + round, FieldType.LONG);
                DocumentUpdate first = replace(round, FieldValue.ofLong(asLong, 1));
                DocumentUpdate second = replace(-1 - round, ofOtherType(asLong.name()));
                List<Future<AppliedBatch>> batches = new ArrayList<>();
                for (DocumentUpdate update : List.of(first, second))
                    batches.add(executor.submit(() -> {
                        barrier.await();
                        return engine.apply(List.of(update));
                    }));
                assertThat(batches.get(0).get().rejections().size() + batches.get(1).get().rejections().size())
                .isEqualTo(1);
                if (round % 50 == 0)
                    engine.refresh();
            }
        }
        finally
        {
            executor.shutdown();
        }
        engine.refresh();
        assertThat(engine.failure()).isNull();
        assertThat(tokens(engine)).hasSize(rounds);
        assertThat(engine.statistics().removedDocuments()).isZero();
    }

    /**
     * What the engine does not find before it writes.
     */
    @Test
    public void testSearchesBesideADocumentThatLuceneRejects() throws Exception
    {
        ShardEngine engine = create("shard");
        List<Long> applied = new ArrayList<>();
        for (long token = -20; token <= 20; token++)
        {
            apply(engine, replace(token));
            applied.add(token);
        }
        List<IndexableField> twoTypes = List.of(new NumericDocValuesField("x", 1),
                                                new BinaryDocValuesField("x", new BytesRef()));
        assertThatThrownBy(() -> writer(engine).addDocument(twoTypes)).isInstanceOf(IllegalArgumentException.class);
        engine.refresh();
        assertThat(engine.statistics().removedDocuments()).isEqualTo(1);
        assertIntervals(engine, applied);
        engine.commit(() -> data("first"));
        engine.close();
        assertIntervals(open("shard"), applied);
    }

    @Test
    public void testTypesAfterShardsThatCannotBeAdded() throws Exception
    {
        FieldDescription added = FieldDescription.of("added", FieldType.LONG);
        ShardEngine other = create("other");
        apply(other, replace(9, FieldValue.ofLong(added, 1), ofOtherType(LONG.name())));
        other.commit(() -> data("other"));
        other.close();

        ShardEngine engine = create("shard");
        apply(engine, replace(1, FieldValue.ofLong(LONG, 1)));
        engine.refresh();
        assertThatThrownBy(() -> engine.addShards(List.of(directory("other"))))
        .isInstanceOf(IllegalArgumentException.class);
        assertRejected(engine, replace(2, ofOtherType(added.name())), replace(2, ofOtherType(LONG.name())));
        assertThat(engine.refresh()).isFalse();
        apply(engine, replace(2, FieldValue.ofLong(added, 1), FieldValue.ofLong(LONG, 1)));
        engine.refresh();
        assertThat(tokens(engine)).containsExactly(1L, 2L);
        assertNothingRemoved(engine, 2);
    }

    @Test
    public void testValuesOfTheFieldsOfTheEngine() throws Exception
    {
        ShardEngine engine = create("shard");
        for (int i = 0; i < 2; i++)
        {
            assertRejected(engine, replace(1, FieldValue.ofBytes(FieldDescription.KEY, bytes("x"))),
                           replace(1, FieldValue.ofLong(FieldDescription.TOKEN, 1)));
            assertThat(engine.refresh()).isFalse();
            assertNothingRemoved(engine, i);
            // the second time the shard knows the fields
            apply(engine, replace(1));
            engine.refresh();
        }
    }

    @Test
    public void testMethodsThatAnInterruptDoesNotFail() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1));
        engine.commit(() -> data("first"));
        for (ThrowableAssert.ThrowingCallable call : List.<ThrowableAssert.ThrowingCallable>of(
             () -> factory.create(directory("new"), data("new"), ShardRole.SERVING),
             () -> factory.open(directory("shard"), ShardRole.SERVING),
             () -> factory.readLastCommit(directory("shard"))))
        {
            Thread.currentThread().interrupt();
            Throwable thrown = catchThrowable(call);
            assertThat(Thread.interrupted()).isTrue();
            assertThat(thrown).isInstanceOf(IOException.class).isNotInstanceOf(EngineFailedException.class);
        }
        Thread.currentThread().interrupt();
        engine.maybeMerge();
        engine.pinLastCommit().close();
        engine.acquireReader().close();
        engine.statistics();
        assertThat(Thread.interrupted()).isTrue();
        engine.refresh();
        engine.commit(() -> data("second"));
        engine.close();

        Thread.currentThread().interrupt();
        Throwable thrown = catchThrowable(() -> factory.open(directory("shard"), ShardRole.SERVING));
        assertThat(Thread.interrupted()).isTrue();
        assertThat(thrown).isInstanceOf(IOException.class).isNotInstanceOf(EngineFailedException.class);
        assertThat(committedTokens("shard")).containsExactly(1L);
    }

    @Test
    public void testInterruptDuringACommitFailsTheEngine() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1));
        engine.commit(() -> data("first"));
        apply(engine, replace(2));
        try
        {
            assertThatThrownBy(() -> engine.commit(() -> {
                Thread.currentThread().interrupt();
                return data("second");
            })).isInstanceOfSatisfying(EngineFailedException.class,
                                       e -> assertThat(e.reason()).isEqualTo(EngineFailedException.Reason.FAILED));
        }
        finally
        {
            Thread.interrupted();
        }
        assertThat(engine.failure().reason()).isEqualTo(EngineFailedException.Reason.FAILED);
        engine.close();
        assertThat(committedTokens("shard")).containsExactly(1L);
    }

    @Test
    public void testErrorIsGivenToTheInspector() throws Exception
    {
        AssertionError error = new AssertionError("in a write");
        AtomicBoolean failing = new AtomicBoolean();
        // once: Lucene cannot add an error to itself as a suppressed one
        LuceneShards shards = new LuceneShards(settings, path -> {
            if (failing.compareAndSet(true, false))
                throw error;
        }, new InMemoryMergeExecutor(guard));
        List<Throwable> inspected = new ArrayList<>();
        BiConsumer<Throwable, Boolean> handler = JVMStabilityInspector.getGlobalErrorHandler();
        JVMStabilityInspector.setGlobalErrorHandler((t, uncaught) -> inspected.add(t));
        try (ShardEngine engine = shards.create(directory("shard"), data("created"), ShardRole.SERVING))
        {
            apply(engine, replace(1));
            failing.set(true);
            assertThatThrownBy(engine::refresh).isInstanceOf(EngineFailedException.class).hasCause(error);
            assertThatThrownBy(engine::refresh).isInstanceOf(EngineFailedException.class);
            assertThat(inspected).containsExactly(error);
        }
        finally
        {
            JVMStabilityInspector.setGlobalErrorHandler(handler);
        }
    }

    /** The file of the commit itself, or another file that the first segment has. */
    private static Path file(PinnedCommit commit, String part)
    {
        return commit.files().stream().filter(file -> file.getFileName().toString().contains(part)).findFirst().get();
    }

    private static void damage(Path file) throws IOException
    {
        FileDamage.flip(file, 0, (int) Files.size(file));
    }

    private static void assertDamaged(ShardEngine engine, ThrowableAssert.ThrowingCallable call)
    {
        assertThatThrownBy(call)
        .isInstanceOfSatisfying(EngineFailedException.class,
                                e -> assertThat(e.reason()).isEqualTo(EngineFailedException.Reason.CORRUPT));
        assertThat(engine.failure().reason()).isEqualTo(EngineFailedException.Reason.CORRUPT);
    }

    private static void assertDamagedForThePinOnly(ShardEngine engine, ThrowableAssert.ThrowingCallable call)
    {
        assertThatThrownBy(call).isInstanceOf(IOException.class).isNotInstanceOf(EngineFailedException.class);
        assertThat(engine.failure()).isNull();
    }

    @Test
    public void testDamagedFileOfAnOldPin() throws Exception
    {
        for (String part : List.of("segments_", ".si", ".tim"))
        {
            ShardEngine engine = create("shard" + part);
            apply(engine, replace(1));
            engine.commit(() -> data("first"));
            engine.refresh();
            PinnedCommit old = engine.pinLastCommit();
            engine.deleteAll();
            apply(engine, replace(2));
            engine.commit(() -> data("second"));
            engine.refresh();
            PinnedCommit last = engine.pinLastCommit();

            damage(file(old, part));
            assertDamagedForThePinOnly(engine, () -> old.verify(() -> false));
            assertDamagedForThePinOnly(engine, old::openReader);
            try (ShardReader reader = last.openReader())
            {
                assertThat(tokens(reader)).containsExactly(2L);
            }
            last.verify(() -> false);

            damage(file(last, part));
            assertDamaged(engine, last::openReader);
            old.close();
            last.close();
        }
    }

    @Test
    public void testMissingFileThatAnOldPinSharesWithTheLastCommit() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1));
        engine.commit(() -> data("first"));
        PinnedCommit old = engine.pinLastCommit();
        apply(engine, replace(2));
        engine.commit(() -> data("second"));
        Files.delete(file(old, ".si"));
        assertDamaged(engine, old::openReader);
        old.close();
    }

    @Test
    public void testDamagedFileOfAPinThatAReaderUses() throws Exception
    {
        // the reader is that of the last refresh, or an older one that is still open
        for (boolean refreshed : new boolean[]{ false, true })
        {
            ShardEngine engine = create("shard" + refreshed);
            apply(engine, replace(1));
            engine.commit(() -> data("first"));
            engine.refresh();
            PinnedCommit old = engine.pinLastCommit();
            ShardReader reader = engine.acquireReader();
            engine.deleteAll();
            engine.commit(() -> data("second"));
            if (refreshed)
                engine.refresh();
            Path file = file(old, ".tim");
            byte[] content = Files.readAllBytes(file);
            damage(file);
            if (refreshed)
            {
                assertDamaged(engine, () -> old.verify(() -> false));
                reader.close();
            }
            else
            {
                reader.close();
                assertDamaged(engine, old::openReader);
            }
            Files.write(file, content);
            old.close();
        }
    }

    @Test
    public void testReaderThatIsClosedDoesNotCountForDamage() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1));
        engine.commit(() -> data("first"));
        engine.refresh();
        try (PinnedCommit old = engine.pinLastCommit())
        {
            engine.acquireReader().close();
            engine.deleteAll();
            engine.commit(() -> data("second"));
            engine.refresh();
            damage(file(old, ".tim"));
            assertDamagedForThePinOnly(engine, () -> old.verify(() -> false));
        }
    }

    @Test
    public void testOpeningBesideADamagedOldCommit() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1));
        engine.commit(() -> data("first"));
        PinnedCommit old = engine.pinLastCommit();
        apply(engine, replace(2));
        engine.commit(() -> data("second"));
        engine.close();
        Path file = file(old, "segments_");
        damage(file);

        ShardEngine again = open("shard");
        assertThat(again.openedCommit()).isEqualTo(data("second"));
        assertThat(tokens(again)).containsExactly(1L, 2L);
        assertThat(file).doesNotExist();
    }

    @Test
    public void testDamagedLastCommitLeavesTheOldOne() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1));
        engine.commit(() -> data("first"));
        PinnedCommit old = engine.pinLastCommit();
        engine.deleteAll();
        apply(engine, replace(2));
        engine.commit(() -> data("second"));
        PinnedCommit last = engine.pinLastCommit();
        engine.close();
        damage(file(last, "segments_"));

        assertThatThrownBy(() -> open("shard"))
        .isInstanceOfSatisfying(EngineFailedException.class,
                                e -> assertThat(e.reason()).isEqualTo(EngineFailedException.Reason.CORRUPT));
        assertThat(old.files()).isNotEmpty().allSatisfy(path -> assertThat(path).exists());
        try (ShardReader reader = old.openReader())
        {
            assertThat(tokens(reader)).containsExactly(1L);
        }
    }

    private static IndexWriter writer(ShardEngine engine) throws ReflectiveOperationException
    {
        Field writer = LuceneShardEngine.class.getDeclaredField("writer");
        writer.setAccessible(true);
        return (IndexWriter) writer.get(engine);
    }

    private static void setHeldDocuments(ShardEngine engine, long documents) throws ReflectiveOperationException
    {
        Field pending = IndexWriter.class.getDeclaredField("pendingNumDocs");
        pending.setAccessible(true);
        ((AtomicLong) pending.get(writer(engine))).set(documents);
    }

    /**
     * The ranges are twice as many as the clauses that Lucene allows in a query: given to the writer as one query of
     * Lucene that it looks into, the deletion would make it fail.
     */
    @Test
    public void testDeletionWithMoreClausesThanLuceneAllows() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1, FieldValue.ofLong(EXPIRATION, 1)), replace(2, FieldValue.ofLong(EXPIRATION, -1)));
        List<QueryDescription> ranges = new ArrayList<>();
        for (int i = 0; i < IndexSearcher.getMaxClauseCount(); i++)
            ranges.add(longRange(EXPIRATION, i, i));
        engine.deleteMatching(or(List.of(or(ranges), or(ranges))));
        engine.refresh();
        assertThat(engine.failure()).isNull();
        assertThat(tokens(engine)).containsExactly(2L);
    }

    /** Keeps the merges until the test runs them. */
    private static class WaitingMerges implements MergeExecutor
    {
        final List<MergeTask> submitted = new ArrayList<>();

        @Override
        public void submit(MergeTask task)
        {
            submitted.add(task);
        }

        @Override
        public Collection<MergeTask> merges()
        {
            return submitted;
        }

        @Override
        public void setEffectiveBacklogLimit(int segments)
        {
        }

        @Override
        public boolean shutdown(long timeout, TimeUnit unit)
        {
            return true;
        }
    }

    private static void writeUntilAMergeWaits(ShardEngine engine, WaitingMerges waiting) throws IOException
    {
        for (long token = 0; waiting.submitted.isEmpty(); token++)
        {
            apply(engine, replace(token));
            engine.refresh();
        }
    }

    /**
     * The listener is told of each merge while it runs, on its thread, whether it ends or fails.
     */
    @Test(timeout = 60_000)
    public void testListenerIsToldOfTheMergesThatRun() throws Exception
    {
        List<String> told = new ArrayList<>();
        AtomicBoolean merging = new AtomicBoolean();
        AtomicInteger callsOfMerges = new AtomicInteger();
        IoListener listener = new IoListener()
        {
            @Override
            public void onCompletedIo(Path shardDirectory)
            {
                if (merging.get())
                    callsOfMerges.incrementAndGet();
            }

            @Override
            public Runnable mergeStarted(Path shardDirectory)
            {
                told.add("started " + shardDirectory.getFileName());
                merging.set(true);
                return () -> {
                    told.add("ended");
                    merging.set(false);
                };
            }
        };
        WaitingMerges waiting = new WaitingMerges();
        LuceneShards shards = new LuceneShards(settings, listener, waiting);
        try (ShardEngine engine = shards.create(directory("told"), data("created"), ShardRole.SERVING))
        {
            writeUntilAMergeWaits(engine, waiting);
            assertThat(told).isEmpty();
            waiting.submitted.remove(0).run(bytes -> {});
            assertThat(told).containsExactly("started told", "ended");
            assertThat(callsOfMerges.get()).isPositive();

            told.clear();
            waiting.submitted.clear();
            writeUntilAMergeWaits(engine, waiting);
            assertThatThrownBy(() -> waiting.submitted.remove(0).run(bytes -> {
                throw new AssertionError("test");
            }));
        }
        catch (EngineFailedException e)
        {
            // the engine fails with its merge
        }
        assertThat(told).containsExactly("started told", "ended");
    }

    @Test(timeout = 60_000)
    public void testNothingWaitsForAMergeThatWaits() throws Exception
    {
        WaitingMerges waiting = new WaitingMerges();
        LuceneShards shards = new LuceneShards(settings, path -> {}, waiting);
        try (ShardEngine engine = shards.create(directory("waiting"), data("created"), ShardRole.SERVING))
        {
            writeUntilAMergeWaits(engine, waiting);
            MergeTask first = waiting.submitted.remove(0);
            assertThat(engine.hasPendingMerges()).isTrue();
            // its segments are not given to another merge
            engine.maybeMerge();
            assertThat(waiting.submitted).isEmpty();
            engine.commit(() -> data("first"));
            engine.deleteAll();
            assertThat(first.isStopped()).isTrue();
            assertThat(engine.hasPendingMerges()).isFalse();
            first.run(bytes -> {});
            assertThat(first.writtenBytes()).isZero();

            writeUntilAMergeWaits(engine, waiting);
            MergeTask second = waiting.submitted.remove(0);
            engine.close();
            assertThat(second.isStopped()).isTrue();
            second.run(bytes -> {});
            assertThat(engine.failure()).isNull();
        }
    }

    @Test(timeout = 60_000)
    public void testCloseDoesNotWaitForAThrottledMerge() throws Exception
    {
        WaitingMerges waiting = new WaitingMerges();
        LuceneShards shards = new LuceneShards(settings, path -> {}, waiting);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (ShardEngine engine = shards.create(directory("waiting"), data("created"), ShardRole.SERVING))
        {
            writeUntilAMergeWaits(engine, waiting);
            MergeTask merge = waiting.submitted.remove(0);
            CountDownLatch throttled = new CountDownLatch(1);
            Future<?> run = executor.submit(() -> merge.run(bytes -> {
                throttled.countDown();
                while (!merge.isStopped())
                    Thread.yield();
            }));
            throttled.await();
            // the writer goes on meanwhile
            apply(engine, replace(1000));
            engine.refresh();
            engine.commit(() -> data("last"));
            engine.close();
            run.get();
            assertThat(merge.isStopped()).isTrue();
            assertThat(engine.failure()).isNull();
        }
        finally
        {
            executor.shutdown();
        }
        assertThat(factory.readLastCommit(directory("waiting"))).isEqualTo(data("last"));
    }

    @Test(timeout = 60_000)
    public void testCloseByAnInterruptedThreadWaitsForAMerge() throws Exception
    {
        WaitingMerges waiting = new WaitingMerges();
        LuceneShards shards = new LuceneShards(settings, path -> {}, waiting);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (ShardEngine engine = shards.create(directory("waiting"), data("created"), ShardRole.SERVING))
        {
            writeUntilAMergeWaits(engine, waiting);
            MergeTask merge = waiting.submitted.remove(0);
            CountDownLatch throttled = new CountDownLatch(1);
            CountDownLatch closing = new CountDownLatch(1);
            AtomicBoolean ended = new AtomicBoolean();
            Future<?> run = executor.submit(() -> merge.run(bytes -> {
                throttled.countDown();
                Uninterruptibles.awaitUninterruptibly(closing);
                ended.set(true);
            }));
            throttled.await();
            Thread closer = new Thread(() -> {
                // the engine has told the merge to stop, and waits
                while (!merge.isStopped())
                    Thread.yield();
                closing.countDown();
            });
            closer.start();
            Thread.currentThread().interrupt();
            Throwable thrown = catchThrowable(engine::close);
            boolean endedBefore = ended.get();
            assertThat(Thread.interrupted()).isTrue();
            assertThat(thrown).isNull();
            assertThat(endedBefore).isTrue();
            run.get();
            closer.join();
            assertThat(engine.failure()).isNull();
        }
        finally
        {
            executor.shutdown();
        }
    }

    @Test(timeout = 60_000)
    public void testExpungeWaitsForAMergeThatRuns() throws Exception
    {
        WaitingMerges waiting = new WaitingMerges();
        LuceneShards shards = new LuceneShards(settings, path -> {}, waiting);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (ShardEngine engine = shards.create(directory("waiting"), data("created"), ShardRole.SERVING))
        {
            writeUntilAMergeWaits(engine, waiting);
            MergeTask merge = waiting.submitted.remove(0);
            CountDownLatch started = new CountDownLatch(1);
            CountDownLatch go = new CountDownLatch(1);
            Future<?> run = executor.submit(() -> merge.run(bytes -> {
                started.countDown();
                Uninterruptibles.awaitUninterruptibly(go);
            }));
            started.await();
            // the merge that runs does not reclaim it, but takes the removal over to its new segment
            apply(engine, DocumentUpdate.remove(key(0)));
            CompletableFuture<Void> expunge = CompletableFuture.runAsync(() -> {
                try
                {
                    engine.expungeDeletes(() -> false);
                }
                catch (IOException e)
                {
                    throw new AssertionError(e);
                }
            });
            go.countDown();
            run.get();
            while (waiting.submitted.isEmpty())
                Thread.yield();
            assertThat(expunge).isNotDone();
            waiting.submitted.remove(0).run(bytes -> {});
            expunge.get();
            engine.refresh();
            assertThat(engine.statistics().removedDocuments()).isZero();
        }
        finally
        {
            executor.shutdown();
        }
    }

    @Test(timeout = 60_000)
    public void testCloseBesideChanges() throws Exception
    {
        ExecutorService executor = Executors.newFixedThreadPool(3);
        try
        {
            for (int round = 0; round < 20; round++)
            {
                ShardEngine engine = create("shard" + round);
                CountDownLatch started = new CountDownLatch(3);
                List<Future<?>> changes = new ArrayList<>();
                changes.add(executor.submit(() -> untilClosed(started, token -> apply(engine, replace(token)))));
                changes.add(executor.submit(() -> untilClosed(started, token -> engine.refresh())));
                changes.add(executor.submit(() -> untilClosed(started, token -> engine.acquireReader().close())));
                started.await();
                engine.close();
                for (Future<?> change : changes)
                    change.get();
                assertThat(engine.failure()).isNull();
            }
        }
        finally
        {
            executor.shutdown();
        }
    }

    private interface Change
    {
        void apply(long token) throws IOException;
    }

    private static Void untilClosed(CountDownLatch started, Change change) throws IOException
    {
        for (long token = 0; ; token++)
        {
            try
            {
                change.apply(token);
                started.countDown();
            }
            catch (IllegalStateException e)
            {
                assertThat(e).hasMessageContaining("is closed");
                return null;
            }
        }
    }

    /**
     * The same random changes on the reference implementation, which also finds the errors of this test.
     */
    @Test
    public void testSameContentAsTheReference() throws Exception
    {
        for (long seed = 0; seed < 30; seed++)
        {
            try
            {
                compareWithTheReference(new Random(seed), "seed" + seed);
            }
            catch (Throwable t)
            {
                throw new AssertionError("Seed " + seed, t);
            }
        }
    }

    private void compareWithTheReference(Random random, String name) throws Exception
    {
        InMemoryShards references = new InMemoryShards(settings, path -> {}, new InMemoryMergeExecutor(guard));
        ShardEngine engine = create(name);
        ShardEngine reference = references.create(directory(name + "-reference"), data("created"), ShardRole.SERVING);
        Set<DocumentKey> changed = new HashSet<>();
        try
        {
            for (int step = 0; step < 80; step++)
            {
                int kind = random.nextInt(20);
                if (kind < 10)
                {
                    List<DocumentUpdate> updates = new ArrayList<>();
                    for (int i = random.nextInt(8); i >= 0; i--)
                        updates.add(randomUpdate(random, changed));
                    assertThat(rejected(engine.apply(updates))).isEqualTo(rejected(reference.apply(updates)));
                }
                else if (kind < 14)
                {
                    engine.refresh();
                    reference.refresh();
                    changed.clear();
                    assertSameView(engine, reference);
                }
                else if (kind == 14)
                {
                    long first = random.nextInt(20) - 10;
                    TokenIntervals tokens = TokenIntervals.of(first, first + random.nextInt(4));
                    engine.deleteTokens(tokens);
                    reference.deleteTokens(tokens);
                    refreshBoth(engine, reference, changed);
                }
                else if (kind == 15)
                {
                    QueryDescription query = longRange(EXPIRATION, 0, random.nextInt(4));
                    engine.deleteMatching(query);
                    reference.deleteMatching(query);
                }
                else if (kind == 16 && random.nextInt(4) == 0)
                {
                    engine.deleteAll();
                    reference.deleteAll();
                    refreshBoth(engine, reference, changed);
                }
                else if (kind == 17)
                {
                    engine.expungeDeletes(() -> false);
                    engine.refresh();
                    reference.refresh();
                    changed.clear();
                }
                else if (kind == 18)
                {
                    CommitData data = data("commit" + step);
                    engine.commit(() -> data);
                    reference.commit(() -> data);
                }
                else if (kind == 19)
                {
                    engine.close();
                    reference.close();
                    engine = open(name);
                    reference = references.open(directory(name + "-reference"), ShardRole.SERVING);
                    changed.clear();
                    assertThat(engine.openedCommit()).isEqualTo(reference.openedCommit());
                    assertSameView(engine, reference);
                }
            }
        }
        finally
        {
            engine.close();
            reference.close();
        }
    }

    private static List<DocumentUpdate> rejected(AppliedBatch batch)
    {
        List<DocumentUpdate> updates = new ArrayList<>();
        for (AppliedBatch.Rejection rejection : batch.rejections())
            updates.add(rejection.update());
        return updates;
    }

    private static void refreshBoth(ShardEngine engine, ShardEngine reference, Set<DocumentKey> changed)
    throws IOException
    {
        engine.refresh();
        reference.refresh();
        changed.clear();
    }

    /**
     * There are few tokens, with three keys each. Two of the keys have the same term.
     */
    private static DocumentUpdate randomUpdate(Random random, Set<DocumentKey> changed)
    {
        long token = random.nextInt(24) - 10;
        String name = token + "abc".substring(0, 1 + random.nextInt(3));
        DocumentKey key = name.length() == Long.toString(token).length() + 1
                          ? key(token, name)
                          : DocumentKey.withHashedTerm(bytes("hash" + token), bytes(name), token);
        int kind = random.nextInt(10);
        if (kind == 0)
        {
            changed.add(key);
            return DocumentUpdate.remove(key);
        }

        // rejected before its token is reached
        if (random.nextInt(20) == 0)
            return replace(DocumentKey.of(Bytes.wrap(new byte[InMemoryShardEngine.MAX_TERM_LENGTH + 1]), key.key(),
                                          token), version("too long"));

        List<FieldValue> values = new ArrayList<>();
        values.add(version("v" + random.nextInt()));
        if (random.nextBoolean())
            values.add(FieldValue.ofLong(EXPIRATION, random.nextInt(10)));
        if (random.nextBoolean())
            values.add(FieldValue.mark(RECHECK));
        if (random.nextBoolean())
            values.add(FieldValue.ofLong(VECTOR_ID, random.nextInt()));
        if (random.nextBoolean())
            values.add(FieldValue.ofLong(VECTOR_HASH, random.nextLong()));
        if (random.nextInt(20) == 0)
            values.add(FieldValue.ofBytes(ANY, Bytes.wrap(new byte[InMemoryShardEngine.MAX_TERM_LENGTH + 1])));
        DocumentDescription document = kind < 4 ? DocumentDescription.tombstone(key, values)
                                                : DocumentDescription.document(key, values);
        if (kind > 7 && !changed.contains(key))
            return DocumentUpdate.replaceKeepingVectors(document);
        changed.add(key);
        return DocumentUpdate.replace(document);
    }

    private static void assertSameView(ShardEngine engine, ShardEngine reference) throws IOException
    {
        try (ShardReader reader = engine.acquireReader(); ShardReader expected = reference.acquireReader())
        {
            assertThat(documents(reader)).isEqualTo(documents(expected));
            for (TokenIntervals intervals : List.of(TokenIntervals.of(3, 11), TokenIntervals.of(-6, -2),
                                                    TokenIntervals.of(-4, 1)))
            {
                assertThat(reader.count(everyDocument(), intervals, () -> false))
                .isEqualTo(expected.count(everyDocument(), intervals, () -> false));
                OptionalLong median = reader.medianToken(intervals);
                assertThat(median.isEmpty() || intervals.contains(median.getAsLong())).isTrue();
            }
            for (QueryDescription query : List.of(QueryDescription.term(FieldDescription.KEY, bytes("hash4")),
                                                  longRange(EXPIRATION, 2, 5)))
                assertThat(tokens(reader, query)).isEqualTo(tokens(expected, query));
        }
        // a merge that runs holds the documents of a segment that the refresh dropped
        awaitMerges(engine);
        ShardStatistics statistics = engine.statistics();
        assertThat(statistics.liveDocuments()).isEqualTo(reference.statistics().liveDocuments());
        assertThat(statistics.tombstones()).isEqualTo(reference.statistics().tombstones());
        // less when the refresh was followed by a merge
        assertThat(statistics.heldDocuments())
        .isLessThanOrEqualTo(statistics.liveDocuments() + statistics.tombstones() + statistics.removedDocuments());
    }

    private static List<String> documents(ShardReader reader) throws IOException
    {
        List<String> documents = new ArrayList<>();
        SearchRequest request = SearchRequest.builder(everyDocument(), TokenIntervals.ALL, 5).withTombstones().build();
        try (SearchCursor cursor = reader.search(request))
        {
            while (cursor.next())
            {
                String document = describe(cursor);
                documents.add(document);
                DocumentKey key = DocumentKey.of(term(cursor), cursor.key(), cursor.token());
                assertThat(describe(reader.lookup(key))).isEqualTo(document);
            }
        }
        return documents;
    }

    private static Bytes term(StoredDocument document) throws IOException
    {
        String key = new String(document.key().array(), StandardCharsets.UTF_8);
        String token = Long.toString(document.token());
        return key.length() == token.length() + 1 ? key(document.token(), key).term() : bytes("hash" + token);
    }

    private static String describe(StoredDocument document) throws IOException
    {
        return document.token() + " " + document.key() + " " + document.isTombstone()
               + " " + document.bytesValue(VERSION) + " " + document.hasValue(RECHECK)
               + " " + (document.hasValue(EXPIRATION) ? document.longValue(EXPIRATION) : null)
               + " " + (document.hasValue(VECTOR_ID) ? document.longValue(VECTOR_ID) : null)
               + " " + (document.hasValue(VECTOR_HASH) ? document.longValue(VECTOR_HASH) : null);
    }
}
