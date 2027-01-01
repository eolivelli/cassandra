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
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;

import com.google.common.util.concurrent.Uninterruptibles;

import org.apache.commons.io.FileUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.assertj.core.api.ThrowableAssert;

import static org.apache.cassandra.index.json.engine.EngineFailedException.Reason.CORRUPT;
import static org.apache.cassandra.index.json.engine.QueryDescription.and;
import static org.apache.cassandra.index.json.engine.QueryDescription.andNot;
import static org.apache.cassandra.index.json.engine.QueryDescription.doubleRange;
import static org.apache.cassandra.index.json.engine.QueryDescription.doubles;
import static org.apache.cassandra.index.json.engine.QueryDescription.everyDocument;
import static org.apache.cassandra.index.json.engine.QueryDescription.longRange;
import static org.apache.cassandra.index.json.engine.QueryDescription.longs;
import static org.apache.cassandra.index.json.engine.QueryDescription.marked;
import static org.apache.cassandra.index.json.engine.QueryDescription.noDocument;
import static org.apache.cassandra.index.json.engine.QueryDescription.or;
import static org.apache.cassandra.index.json.engine.QueryDescription.pointRange;
import static org.apache.cassandra.index.json.engine.QueryDescription.term;
import static org.apache.cassandra.index.json.engine.QueryDescription.termRange;
import static org.apache.cassandra.index.json.engine.QueryDescription.terms;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * The contract of {@link ShardEngine}. Every implementation has a subclass that passes it.
 */
public abstract class ShardEngineTester
{
    private static final int WINDOW = 10;

    protected static final FieldDescription VERSION = FieldDescription.of("_ver", FieldType.VERSION);
    protected static final FieldDescription EXPIRATION = FieldDescription.of("_ldt", FieldType.INDEXED_LONG_VALUE);
    protected static final FieldDescription PURGE_BASE = FieldDescription.of("_pb", FieldType.INDEXED_LONG_VALUE);
    protected static final FieldDescription EPOCH = FieldDescription.of("_epoch", FieldType.INDEXED_LONG_VALUE);
    protected static final FieldDescription VALID = FieldDescription.of("_doc", FieldType.MARK);
    protected static final FieldDescription RECHECK = FieldDescription.of("_recheck", FieldType.MARK);
    protected static final FieldDescription LATE = FieldDescription.of("_late", FieldType.MARK);
    protected static final FieldDescription CUT = FieldDescription.of("_trunc", FieldType.TERMS);
    protected static final FieldDescription ANY = FieldDescription.of("_any", FieldType.TERMS);
    protected static final FieldDescription ANY_NUMBER = FieldDescription.of("_anyn", FieldType.BYTES_POINT);
    protected static final FieldDescription STRING = FieldDescription.of("s:p", FieldType.KEYWORD);
    protected static final FieldDescription DOUBLE = FieldDescription.of("d:p", FieldType.DOUBLE);
    protected static final FieldDescription LONG = FieldDescription.of("l:p", FieldType.LONG);
    protected static final FieldDescription BOOLEAN = FieldDescription.of("b:p", FieldType.BOOLEAN);
    protected static final FieldDescription ELEMENT = FieldDescription.of("c:p", FieldType.KEYWORD);
    protected static final FieldDescription LENGTH = FieldDescription.of("n:p", FieldType.INT);
    protected static final FieldDescription SORT_KEY = FieldDescription.of("o:1f:p", FieldType.SORT_KEY);
    protected static final FieldDescription NUMBERS = FieldDescription.of("an:1f:p", FieldType.DOUBLE_VALUES);
    protected static final FieldDescription DATES = FieldDescription.of("at:1f:p", FieldType.LONG_VALUES);
    protected static final FieldDescription SCALARS = FieldDescription.of("as:1f:p", FieldType.BYTES_VALUES);
    protected static final FieldDescription TEXT = FieldDescription.of("x:1f", FieldType.TEXT);
    protected static final FieldDescription TEXT_OF_PATH = FieldDescription.of("xp:1f", FieldType.TEXT_WITHOUT_NORMS);
    protected static final FieldDescription VECTOR_ID = FieldDescription.vectorId("1f");
    protected static final FieldDescription VECTOR_HASH = FieldDescription.vectorHash("1f");
    protected static final FieldDescription OTHER_VECTOR_ID = FieldDescription.vectorId("2f");

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    protected ShardEngine.Factory factory;
    private final List<AutoCloseable> opened = new ArrayList<>();

    protected static final int DELETES_PERCENT_ALLOWED = 20;
    protected static final int PURGE_MERGE_THRESHOLD_PERCENT = 10;
    protected volatile long maxSegmentBytes = 5L << 30;
    protected volatile long maxBufferedBytes = 64L << 20;
    protected final Guard guard = new Guard();
    protected MergeExecutor merges;
    /** The directories of which some I/O has completed. */
    private final Map<Path, AtomicLong> completedIo = new ConcurrentHashMap<>();

    protected abstract MergeExecutor createMergeExecutor(MergeGuard guard);

    /**
     * @param merges as made by {@link #createMergeExecutor}
     */
    protected abstract ShardEngine.Factory createFactory(EngineSettings settings, IoListener listener,
                                                         MergeExecutor merges) throws IOException;

    /** Decides on each merge, and keeps those it was asked for. */
    protected static class Guard implements MergeGuard
    {
        volatile Predicate<MergeTask> decision = task -> true;
        final List<MergeTask> asked = new CopyOnWriteArrayList<>();
        final List<MergeTask> started = new CopyOnWriteArrayList<>();
        final List<MergeTask> ended = new CopyOnWriteArrayList<>();

        @Override
        public boolean tryStart(MergeTask task)
        {
            asked.add(task);
            if (!decision.test(task))
                return false;
            started.add(task);
            return true;
        }

        @Override
        public void ended(MergeTask task)
        {
            ended.add(task);
        }
    }

    private class Settings implements EngineSettings
    {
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
            return PURGE_MERGE_THRESHOLD_PERCENT;
        }

        @Override
        public long maxBufferedBytes()
        {
            return maxBufferedBytes;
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

        @Override
        public String tableName()
        {
            return "keyspace.table";
        }
    }

    private void countCompletedIo(Path directory)
    {
        completedIo.computeIfAbsent(directory, ignored -> new AtomicLong()).incrementAndGet();
    }

    private long completedIo(String name)
    {
        AtomicLong count = completedIo.get(directory(name));
        return count == null ? 0 : count.get();
    }

    @Before
    public void prepareFactory() throws IOException
    {
        merges = createMergeExecutor(guard);
        factory = createFactory(new Settings(), this::countCompletedIo, merges);
    }

    @After
    public void closeAll() throws Exception
    {
        Collections.reverse(opened);
        for (AutoCloseable closeable : opened)
            closeable.close();
        assertThat(merges.shutdown(1, TimeUnit.MINUTES)).isTrue();
        assertThat(merges.merges()).isEmpty();
        assertThat(guard.ended).containsExactlyInAnyOrderElementsOf(guard.started);
    }

    protected Path directory(String name)
    {
        return folder.getRoot().toPath().resolve(name);
    }

    protected ShardEngine create(String name) throws IOException
    {
        return closeAtEnd(factory.create(directory(name), data("created"), ShardRole.SERVING));
    }

    protected ShardEngine open(String name) throws IOException
    {
        return closeAtEnd(factory.open(directory(name), ShardRole.SERVING));
    }

    private <T extends AutoCloseable> T closeAtEnd(T closeable)
    {
        opened.add(closeable);
        return closeable;
    }

    protected static CommitData data(String value)
    {
        return new CommitData(Map.of("name", value), Set.of());
    }

    protected static Bytes bytes(String text)
    {
        return Bytes.wrap(text.getBytes(StandardCharsets.UTF_8));
    }

    protected static DocumentKey key(long token, String key)
    {
        return DocumentKey.of(bytes("0" + key), bytes(key), token);
    }

    protected static DocumentKey key(long token)
    {
        return key(token, "key" + token);
    }

    protected static DocumentUpdate replace(DocumentKey key, FieldValue... values)
    {
        return DocumentUpdate.replace(DocumentDescription.document(key, Arrays.asList(values)));
    }

    protected static DocumentUpdate replace(long token, FieldValue... values)
    {
        return replace(key(token), values);
    }

    protected static DocumentUpdate add(long token, FieldValue... values)
    {
        return DocumentUpdate.add(DocumentDescription.document(key(token), Arrays.asList(values)));
    }

    protected static DocumentUpdate tombstone(long token, FieldValue... values)
    {
        return DocumentUpdate.replace(DocumentDescription.tombstone(key(token), Arrays.asList(values)));
    }

    protected static DocumentUpdate placeholder(long token, FieldValue... values)
    {
        return DocumentUpdate.replaceKeepingVectors(DocumentDescription.document(key(token), Arrays.asList(values)));
    }

    protected static FieldValue version(String version)
    {
        return FieldValue.ofBytes(VERSION, bytes(version));
    }

    protected static void apply(ShardEngine engine, DocumentUpdate... updates) throws IOException
    {
        assertThat(engine.apply(Arrays.asList(updates)).rejections()).isEmpty();
    }

    /** The tokens of all the documents of the last refresh, without the tombstones. */
    protected static List<Long> tokens(ShardEngine engine) throws IOException
    {
        try (ShardReader reader = engine.acquireReader())
        {
            return tokens(reader);
        }
    }

    protected static List<Long> tokens(ShardReader reader) throws IOException
    {
        return tokens(reader, everyDocument());
    }

    protected static List<Long> tokens(ShardReader reader, QueryDescription query) throws IOException
    {
        return tokens(reader, SearchRequest.builder(query, TokenIntervals.ALL, WINDOW).build());
    }

    protected static List<Long> tokens(ShardReader reader, SearchRequest request) throws IOException
    {
        List<Long> tokens = new ArrayList<>();
        try (SearchCursor cursor = reader.search(request))
        {
            while (cursor.next())
                tokens.add(cursor.token());
            assertThat(cursor.isExhausted()).isTrue();
        }
        return tokens;
    }

    private static SearchRequest.Builder searchAll(int maxWindowMatches)
    {
        return SearchRequest.builder(everyDocument(), TokenIntervals.ALL, maxWindowMatches);
    }

    protected static List<Long> tokensWithTombstones(ShardReader reader) throws IOException
    {
        return tokens(reader, searchAll(WINDOW).withTombstones().build());
    }

    /** The tokens in the last commit of a closed shard. */
    protected List<Long> committedTokens(String name) throws IOException
    {
        try (ShardEngine engine = factory.open(directory(name), ShardRole.SERVING))
        {
            return tokens(engine);
        }
    }

    private static Bytes storedVersion(ShardReader reader, DocumentKey key) throws IOException
    {
        StoredDocument document = reader.lookup(key);
        return document == null ? null : document.bytesValue(VERSION);
    }

    @Test
    public void testRefreshMakesChangesVisible() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(2), replace(1));
        assertThat(tokens(engine)).isEmpty();
        engine.commit(() -> data("first"));
        assertThat(tokens(engine)).isEmpty();

        try (ShardReader before = engine.acquireReader())
        {
            assertThat(engine.refresh()).isTrue();
            assertThat(engine.refresh()).isFalse();
            assertThat(tokens(engine)).containsExactly(1L, 2L);
            assertThat(tokens(before)).isEmpty();
        }
    }

    @Test
    public void testReaderDoesNotChange() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1, version("a")), replace(2));
        engine.refresh();
        ShardReader reader = engine.acquireReader();
        apply(engine, replace(1, version("b")), DocumentUpdate.remove(key(2)), replace(3));
        engine.refresh();
        engine.commit(() -> data("first"));
        engine.expungeDeletes(() -> false);
        engine.close();

        assertThat(tokens(reader)).containsExactly(1L, 2L);
        assertThat(storedVersion(reader, key(1))).isEqualTo(bytes("a"));
        reader.close();
    }

    @Test
    public void testOnlyCommittedChangesAreDurable() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1), replace(2));
        engine.commit(() -> data("first"));
        apply(engine, replace(3), DocumentUpdate.remove(key(1)));
        engine.refresh();
        assertThat(tokens(engine)).containsExactly(2L, 3L);
        engine.close();

        ShardEngine again = open("shard");
        assertThat(again.openedCommit()).isEqualTo(data("first"));
        assertThat(tokens(again)).containsExactly(1L, 2L);
    }

    @Test
    public void testCommitContainsSequencesUpToItsOwn() throws Exception
    {
        ShardEngine engine = create("shard");
        long first = engine.apply(List.of(replace(1), replace(2))).sequence();
        long firstCommit = engine.commit(() -> data("first"));
        assertThat(firstCommit).isGreaterThanOrEqualTo(first);

        long update = engine.apply(List.of(replace(3))).sequence();
        long deletion = engine.deleteTokens(TokenIntervals.of(1, 1));
        assertThat(update).isGreaterThan(firstCommit);
        assertThat(deletion).isGreaterThan(update);
        assertThat(engine.commit(() -> data("second"))).isGreaterThanOrEqualTo(deletion);
    }

    @Test
    public void testLastUpdateOfAKeyCounts() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1, version("a")), replace(1, version("b")), replace(2), DocumentUpdate.remove(key(2)),
              DocumentUpdate.remove(key(3)), replace(3, version("c")), DocumentUpdate.remove(key(4)));
        engine.refresh();
        try (ShardReader reader = engine.acquireReader())
        {
            assertThat(tokens(reader)).containsExactly(1L, 3L);
            assertThat(storedVersion(reader, key(1))).isEqualTo(bytes("b"));
            assertThat(storedVersion(reader, key(3))).isEqualTo(bytes("c"));
        }
    }

    @Test
    public void testKeysWithOneTermAreDifferentKeys() throws Exception
    {
        DocumentKey first = DocumentKey.withHashedTerm(bytes("hash"), bytes("a"), 1);
        DocumentKey second = DocumentKey.withHashedTerm(bytes("hash"), bytes("b"), 2);
        ShardEngine engine = create("shard");
        apply(engine, replace(first, version("1")), replace(second, version("2")));
        engine.refresh();
        try (ShardReader reader = engine.acquireReader())
        {
            assertThat(storedVersion(reader, first)).isEqualTo(bytes("1"));
            assertThat(storedVersion(reader, second)).isEqualTo(bytes("2"));
            assertThat(tokens(reader, term(FieldDescription.KEY, bytes("hash")))).containsExactly(1L, 2L);
        }
        apply(engine, DocumentUpdate.remove(first));
        engine.refresh();
        assertThat(tokens(engine)).containsExactly(2L);
    }

    @Test
    public void testRejectedUpdateChangesNothing() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1, version("a")));

        DocumentUpdate longTerm = replace(1, version("b"), FieldValue.ofBytes(ANY, Bytes.wrap(new byte[32767])));
        DocumentUpdate longTermOfNewKey = replace(2, FieldValue.ofBytes(ANY, Bytes.wrap(new byte[32767])));
        FieldValue longestTerm = FieldValue.ofBytes(ANY, Bytes.wrap(new byte[32766]));
        AppliedBatch batch = engine.apply(List.of(replace(3), longTerm, longTermOfNewKey, replace(4, longestTerm)));
        assertThat(batch.rejections()).extracting(AppliedBatch.Rejection::update)
                                      .containsExactly(longTerm, longTermOfNewKey);
        assertThat(batch.rejections()).extracting(AppliedBatch.Rejection::cause).doesNotContainNull();
        assertThat(engine.failure()).isNull();

        engine.refresh();
        try (ShardReader reader = engine.acquireReader())
        {
            assertThat(tokens(reader)).containsExactly(1L, 3L, 4L);
            assertThat(storedVersion(reader, key(1))).isEqualTo(bytes("a"));
            assertThat(tokens(reader, term(ANY, Bytes.wrap(new byte[32766])))).containsExactly(4L);
        }
    }

    @Test
    public void testSearchesBesideRejectedKeys() throws Exception
    {
        ShardEngine engine = create("shard");
        List<DocumentUpdate> updates = new ArrayList<>();
        List<Long> applied = new ArrayList<>();
        for (long token = -20; token <= 20; token++)
        {
            updates.add(replace(token));
            applied.add(token);
        }
        List<DocumentUpdate> rejected = new ArrayList<>();
        for (long token : new long[]{ -7, 0, 11 })
            rejected.add(replace(DocumentKey.of(Bytes.wrap(new byte[40_000]), bytes("long" + token), token)));
        updates.addAll(20, rejected);
        assertThat(engine.apply(updates).rejections()).extracting(AppliedBatch.Rejection::update)
                                                      .containsExactlyElementsOf(rejected);
        engine.refresh();
        assertIntervals(engine, applied);

        // with nothing else to write
        assertThat(engine.apply(rejected).rejections()).hasSize(rejected.size());
        assertThat(engine.refresh()).isFalse();
        assertThat(engine.failure()).isNull();
        assertThat(engine.statistics().heldDocuments()).isEqualTo(applied.size());
        assertThat(engine.statistics().removedDocuments()).isZero();
        assertIntervals(engine, applied);
        engine.commit(() -> data("first"));
        engine.close();
        assertIntervals(open("shard"), applied);
    }

    /**
     * @param tokens of all the documents, in order
     */
    protected static void assertIntervals(ShardEngine engine, List<Long> tokens) throws IOException
    {
        try (ShardReader reader = engine.acquireReader())
        {
            for (long first = -22; first <= 22; first++)
            {
                for (long last = first; last <= 22; last += 3)
                {
                    TokenIntervals interval = TokenIntervals.of(first, last);
                    List<Long> expected = new ArrayList<>(tokens);
                    expected.removeIf(token -> !interval.contains(token));
                    assertThat(tokens(reader, SearchRequest.builder(everyDocument(), interval, WINDOW).build()))
                    .isEqualTo(expected);
                    assertThat(reader.count(everyDocument(), interval, () -> false)).isEqualTo(expected.size());
                    OptionalLong median = reader.medianToken(interval);
                    if (median.isPresent())
                        assertThat(interval.contains(median.getAsLong())).isTrue();
                    else
                        assertThat(expected).isEmpty();
                }
            }
        }
    }

    @Test
    public void testInterruptedThreadIsTurnedAway() throws Exception
    {
        ShardEngine other = create("other");
        apply(other, replace(9));
        other.commit(() -> data("other"));
        other.close();
        ShardEngine engine = create("shard");
        apply(engine, replace(1), replace(2));
        engine.commit(() -> data("first"));

        assertTurnedAway(() -> engine.split(List.of(part("part", 0, 1))));
        apply(engine, replace(3), DocumentUpdate.remove(key(1)));
        assertTurnedAway(() -> engine.apply(List.of(replace(4))));
        assertTurnedAway(engine::refresh);
        assertTurnedAway(() -> engine.commit(() -> data("interrupted")));
        assertTurnedAway(() -> engine.deleteTokens(TokenIntervals.ALL));
        assertTurnedAway(() -> engine.deleteMatching(everyDocument()));
        assertTurnedAway(engine::deleteAll);
        assertTurnedAway(() -> engine.addShards(List.of(directory("other"))));
        assertTurnedAway(() -> engine.expungeDeletes(() -> false));

        assertThat(engine.failure()).isNull();
        assertThat(directory("part")).doesNotExist();
        assertThat(factory.readLastCommit(directory("shard"))).isEqualTo(data("first"));
        assertThat(tokens(engine)).isEmpty();
        engine.refresh();
        assertThat(tokens(engine)).containsExactly(2L, 3L);
        engine.commit(() -> data("second"));
        engine.close();
        assertThat(committedTokens("shard")).containsExactly(2L, 3L);
    }

    private static void assertTurnedAway(ThrowableAssert.ThrowingCallable call)
    {
        Thread.currentThread().interrupt();
        Throwable thrown = catchThrowable(call);
        assertThat(Thread.interrupted()).isTrue();
        assertThat(thrown).isInstanceOf(OperationStoppedException.class);
    }

    private static void assertClosesOnAnInterruptedThread(AutoCloseable resource)
    {
        Thread.currentThread().interrupt();
        Throwable thrown = catchThrowable(resource::close);
        assertThat(Thread.interrupted()).isTrue();
        assertThat(thrown).isNull();
    }

    private ShardEngine shardWithADocument() throws IOException
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1));
        engine.commit(() -> data("first"));
        engine.refresh();
        return engine;
    }

    /** Leaves the files of the first document to the readers and the pins. */
    private static void replaceEverything(ShardEngine engine) throws IOException
    {
        engine.deleteAll();
        apply(engine, replace(2));
        engine.refresh();
        engine.commit(() -> data("second"));
    }

    private void assertStillWorks(ShardEngine engine) throws IOException
    {
        assertThat(engine.failure()).isNull();
        apply(engine, replace(3));
        engine.refresh();
        engine.commit(() -> data("third"));
        assertThat(engine.failure()).isNull();
        assertThat(tokens(engine)).containsExactly(2L, 3L);
        engine.close();
        assertThat(committedTokens("shard")).containsExactly(2L, 3L);
    }

    @Test
    public void testReaderIsClosedByAnInterruptedThread() throws Exception
    {
        ShardEngine engine = shardWithADocument();
        ShardReader reader = engine.acquireReader();
        replaceEverything(engine);
        assertClosesOnAnInterruptedThread(reader);
        assertStillWorks(engine);
    }

    @Test
    public void testPinIsClosedByAnInterruptedThread() throws Exception
    {
        ShardEngine engine = shardWithADocument();
        PinnedCommit pinned = engine.pinLastCommit();
        replaceEverything(engine);
        assertClosesOnAnInterruptedThread(pinned);
        assertStillWorks(engine);
    }

    @Test
    public void testEngineIsClosedByAnInterruptedThread() throws Exception
    {
        ShardEngine engine = shardWithADocument();
        apply(engine, replace(2));
        assertClosesOnAnInterruptedThread(engine);
        assertThat(engine.failure()).isNull();
        assertThat(committedTokens("shard")).containsExactly(1L);
    }

    @Test
    public void testMergeOnAnInterruptedThreadIsGivenUp() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1), replace(2));
        engine.refresh();
        apply(engine, DocumentUpdate.remove(key(1)));
        guard.decision = task -> {
            Thread.currentThread().interrupt();
            return true;
        };
        try
        {
            // the thread of the executor may be another one
            assertThatThrownBy(() -> engine.expungeDeletes(() -> false)).isInstanceOf(OperationStoppedException.class);
        }
        finally
        {
            Thread.interrupted();
        }
        assertThat(guard.started.get(0).writtenBytes()).isZero();
        assertThat(engine.failure()).isNull();
        guard.decision = task -> true;
        assertReclaimed(engine, 1);
    }

    @Test
    public void testEmptyBatch() throws Exception
    {
        ShardEngine engine = create("shard");
        long sequence = engine.apply(List.of(replace(1))).sequence();
        AppliedBatch empty = engine.apply(List.of());
        assertThat(empty.rejections()).isEmpty();
        assertThat(empty.sequence()).isGreaterThanOrEqualTo(sequence);
        assertThat(engine.commit(() -> data("first"))).isGreaterThanOrEqualTo(empty.sequence());
    }

    @Test
    public void testTombstones() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1, version("a"), FieldValue.mark(VALID)), replace(2));
        apply(engine, tombstone(1, version("b"), FieldValue.mark(LATE)), tombstone(3, version("c")));
        engine.refresh();
        try (ShardReader reader = engine.acquireReader())
        {
            assertThat(tokens(reader)).containsExactly(2L);
            assertThat(tokensWithTombstones(reader)).containsExactly(1L, 2L, 3L);
            assertThat(reader.count(everyDocument(), TokenIntervals.ALL, () -> false)).isEqualTo(1);

            StoredDocument document = reader.lookup(key(1));
            assertThat(document.isTombstone()).isTrue();
            assertThat(document.bytesValue(VERSION)).isEqualTo(bytes("b"));
            assertThat(document.hasValue(LATE)).isTrue();
            assertThat(document.hasValue(VALID)).isFalse();
            assertThat(reader.lookup(key(2)).isTombstone()).isFalse();
        }

        engine.expungeDeletes(() -> false);
        engine.refresh();
        try (ShardReader reader = engine.acquireReader())
        {
            assertThat(tokensWithTombstones(reader)).containsExactly(1L, 2L, 3L);
        }

        apply(engine, replace(1, version("d")));
        engine.deleteTokens(TokenIntervals.of(3, 3));
        engine.refresh();
        try (ShardReader reader = engine.acquireReader())
        {
            assertThat(tokens(reader)).containsExactly(1L, 2L);
            assertThat(tokensWithTombstones(reader)).containsExactly(1L, 2L);
        }
    }

    @Test
    public void testPlaceholderKeepsVectors() throws Exception
    {
        ShardEngine engine = create("shard");
        FieldValue id = FieldValue.ofLong(VECTOR_ID, 7);
        FieldValue hash = FieldValue.ofLong(VECTOR_HASH, 70);
        FieldValue noVector = FieldValue.ofLong(VECTOR_ID, -1);
        FieldValue otherId = FieldValue.ofLong(OTHER_VECTOR_ID, 9);
        FieldValue givenId = FieldValue.ofLong(VECTOR_ID, 100);
        FieldValue givenHash = FieldValue.ofLong(VECTOR_HASH, 1000);
        FieldValue recheck = FieldValue.mark(RECHECK);

        apply(engine, replace(1, version("a"), id, hash), replace(2, noVector), replace(3, otherId),
              replace(4), tombstone(6, noVector));
        engine.refresh();
        apply(engine, placeholder(1, recheck, givenId, givenHash), placeholder(2, recheck, givenId, givenHash),
              placeholder(3, recheck, givenId, givenHash), placeholder(4, recheck, givenId),
              placeholder(5, recheck, noVector),
              placeholder(6, recheck));
        engine.refresh();

        try (ShardReader reader = engine.acquireReader())
        {
            assertThat(tokens(reader, marked(RECHECK))).containsExactly(1L, 2L, 3L, 4L, 5L, 6L);
            assertVectors(reader, 1, 7L, 70L, null);
            assertVectors(reader, 2, -1L, null, null);
            assertVectors(reader, 3, 100L, 1000L, 9L);
            assertVectors(reader, 4, 100L, null, null);
            assertVectors(reader, 5, -1L, null, null);
            assertVectors(reader, 6, -1L, null, null);
            // nothing else is kept
            assertThat(reader.lookup(key(1)).hasValue(VERSION)).isFalse();
        }

        // a second time before the refresh that shows the first
        apply(engine, placeholder(1, recheck), placeholder(3, recheck));
        apply(engine, placeholder(1, recheck), placeholder(3, recheck));
        engine.refresh();
        try (ShardReader reader = engine.acquireReader())
        {
            assertVectors(reader, 1, 7L, 70L, null);
            assertVectors(reader, 3, 100L, 1000L, 9L);
        }
    }

    @Test
    public void testPlaceholderCopiesFromTheViewOnly() throws Exception
    {
        ShardEngine engine = create("shard");
        FieldValue recheck = FieldValue.mark(RECHECK);
        apply(engine, replace(1, FieldValue.ofLong(OTHER_VECTOR_ID, 9)));
        engine.refresh();
        // the view has no id of this index: each placeholder keeps the one it was given, not that of the one before
        apply(engine, placeholder(1, recheck, FieldValue.ofLong(VECTOR_ID, 100)),
              placeholder(2, recheck, FieldValue.ofLong(VECTOR_ID, 100)));
        apply(engine, placeholder(1, recheck, FieldValue.ofLong(VECTOR_ID, 200)),
              placeholder(2, recheck, FieldValue.ofLong(VECTOR_ID, 200)));
        engine.refresh();
        try (ShardReader reader = engine.acquireReader())
        {
            assertVectors(reader, 1, 200L, null, 9L);
            assertVectors(reader, 2, 200L, null, null);
        }
    }

    @Test
    public void testPlaceholderOfADocumentRemovedByAQuery() throws Exception
    {
        ShardEngine engine = create("shard");
        FieldValue given = FieldValue.ofLong(VECTOR_ID, -1);
        apply(engine, replace(1, FieldValue.ofLong(VECTOR_ID, 7), FieldValue.ofLong(VECTOR_HASH, 70)));
        engine.refresh();
        // until the next refresh the document is the one of the view
        engine.deleteMatching(everyDocument());
        apply(engine, placeholder(1, given));
        engine.refresh();
        try (ShardReader reader = engine.acquireReader())
        {
            assertVectors(reader, 1, 7L, 70L, null);
        }
        engine.deleteMatching(everyDocument());
        engine.refresh();
        apply(engine, placeholder(1, given));
        engine.refresh();
        try (ShardReader reader = engine.acquireReader())
        {
            assertVectors(reader, 1, -1L, null, null);
        }
    }

    @Test
    public void testPlaceholderOfAKeyChangedSinceTheLastRefresh() throws Exception
    {
        ShardEngine engine = create("shard");
        FieldValue id = FieldValue.ofLong(VECTOR_ID, 7);
        FieldValue hash = FieldValue.ofLong(VECTOR_HASH, 70);
        FieldValue newId = FieldValue.ofLong(VECTOR_ID, 8);
        FieldValue newHash = FieldValue.ofLong(VECTOR_HASH, 80);
        FieldValue recheck = FieldValue.mark(RECHECK);
        apply(engine, replace(1, id, hash), replace(2, id, hash), replace(3, id, hash), replace(4, id, hash));
        engine.refresh();

        // the caller knows the last document of each key, and gives its vectors or none
        apply(engine, replace(1, newId, newHash), DocumentUpdate.remove(key(2)));
        engine.deleteTokens(TokenIntervals.of(3, 3));
        apply(engine, replace(1, recheck, newId, newHash), replace(2, recheck), replace(3, recheck));
        engine.refresh();
        try (ShardReader reader = engine.acquireReader())
        {
            assertVectors(reader, 1, 8L, 80L, null);
            assertVectors(reader, 2, null, null, null);
            assertVectors(reader, 3, null, null, null);
        }

        engine.deleteAll();
        apply(engine, replace(4, recheck));
        engine.refresh();
        // from the refresh on the engine copies again
        apply(engine, placeholder(4, recheck, id), placeholder(1, recheck, id));
        engine.refresh();
        try (ShardReader reader = engine.acquireReader())
        {
            assertVectors(reader, 4, 7L, null, null);
            assertVectors(reader, 1, 7L, null, null);
        }
    }

    private static void assertVectors(ShardReader reader, long token, Long id, Long hash, Long otherId)
    throws IOException
    {
        StoredDocument document = reader.lookup(key(token));
        assertThat(longOrNull(document, VECTOR_ID)).as("id of %s", token).isEqualTo(id);
        assertThat(longOrNull(document, VECTOR_HASH)).as("hash of %s", token).isEqualTo(hash);
        assertThat(longOrNull(document, OTHER_VECTOR_ID)).as("other id of %s", token).isEqualTo(otherId);
    }

    private static Long longOrNull(StoredDocument document, FieldDescription field) throws IOException
    {
        return document.hasValue(field) ? document.longValue(field) : null;
    }

    @Test
    public void testValueOfEveryDocumentOfACommitInTokenOrder() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(5, FieldValue.ofLong(VECTOR_ID, 50)), tombstone(-3, FieldValue.ofLong(VECTOR_ID, -1)));
        engine.refresh();
        apply(engine, replace(2), replace(key(7, "b"), FieldValue.ofLong(VECTOR_ID, 71)));
        engine.refresh();
        apply(engine, replace(key(7, "a"), FieldValue.ofLong(VECTOR_ID, 70)),
              replace(5, FieldValue.ofLong(VECTOR_ID, 51)));
        engine.commit(() -> data("first"));
        apply(engine, replace(9, FieldValue.ofLong(VECTOR_ID, 90)));
        engine.refresh();

        SearchRequest request = searchAll(WINDOW).withTombstones().build();
        List<String> found = new ArrayList<>();
        try (PinnedCommit commit = engine.pinLastCommit();
             ShardReader reader = commit.openReader();
             SearchCursor cursor = reader.search(request))
        {
            while (cursor.next())
                found.add(cursor.token() + " " + longOrNull(cursor, VECTOR_ID));
        }
        assertThat(found).containsExactly("-3 -1", "2 null", "5 51", "7 70", "7 71");
    }

    @Test
    public void testMatchesAreOrderedByTokenThenKey() throws Exception
    {
        ShardEngine engine = create("shard");
        DocumentKey high = DocumentKey.of(bytes("h"), Bytes.wrap((byte) 0xff), 3);
        DocumentKey low = DocumentKey.of(bytes("l"), Bytes.wrap((byte) 0x7f), 3);
        apply(engine, replace(high), replace(Long.MAX_VALUE));
        engine.refresh();
        apply(engine, replace(Long.MIN_VALUE + 1), replace(low), replace(-1));
        engine.refresh();
        try (ShardReader reader = engine.acquireReader())
        {
            for (int window : new int[]{ 1, 2, 100 })
            {
                List<Bytes> keys = new ArrayList<>();
                try (SearchCursor cursor = reader.search(searchAll(window).build()))
                {
                    while (cursor.next())
                        keys.add(cursor.key());
                    assertThat(cursor.next()).isFalse();
                    assertThat(cursor.isExhausted()).isTrue();
                    assertThat(cursor.visited()).isGreaterThanOrEqualTo(keys.size());
                }
                assertThat(keys).containsExactly(key(Long.MIN_VALUE + 1).key(), key(-1).key(), low.key(), high.key(),
                                                 key(Long.MAX_VALUE).key());
            }
        }
    }

    @Test
    public void testTokenIntervalsOfASearch() throws Exception
    {
        ShardEngine engine = create("shard");
        for (long token = 0; token < 20; token++)
            apply(engine, replace(token));
        engine.refresh();
        TokenIntervals intervals = TokenIntervals.of(List.of(new TokenIntervals.Interval(15, 40),
                                                             new TokenIntervals.Interval(3, 4),
                                                             new TokenIntervals.Interval(-5, 0)));
        try (ShardReader reader = engine.acquireReader())
        {
            assertThat(tokens(reader, SearchRequest.builder(everyDocument(), intervals, WINDOW).build()))
            .containsExactly(0L, 3L, 4L, 15L, 16L, 17L, 18L, 19L);
            assertThat(reader.count(everyDocument(), intervals, () -> false)).isEqualTo(8);
            for (int max = 1; max <= 9; max++)
            {
                AtomicLong visited = new AtomicLong();
                assertThat(reader.count(everyDocument(), intervals, max, visited::addAndGet, () -> false))
                .isEqualTo(Math.min(max, 8));
                assertThat(visited.get()).isBetween((long) Math.min(max, 8), 8L);
            }
            assertThat(tokens(reader, SearchRequest.builder(everyDocument(), TokenIntervals.NONE, WINDOW).build()))
            .isEmpty();
            assertThat(reader.count(everyDocument(), TokenIntervals.NONE, () -> false)).isZero();
        }
    }

    @Test
    public void testSearchContinuesAfterItsStopToken() throws Exception
    {
        ShardEngine engine = create("shard");
        List<Long> matching = new ArrayList<>();
        for (long token = 0; token < 60; token++)
        {
            boolean matches = token >= 30 && token % 7 == 0;
            FieldValue[] values = matches ? new FieldValue[]{ FieldValue.mark(VALID) } : new FieldValue[0];
            // two keys for each token: a search does not stop between them
            apply(engine, replace(key(token, "a" + token), values), replace(key(token, "b" + token), values));
            if (token % 25 == 0)
                engine.refresh();
            if (matches)
            {
                matching.add(token);
                matching.add(token);
            }
        }
        engine.refresh();

        for (long maxVisited : new long[]{ 1, 5, 1000 })
        {
            List<Long> found = new ArrayList<>();
            TokenIntervals left = TokenIntervals.of(0, 100);
            long lastStop = Long.MIN_VALUE;
            while (left != TokenIntervals.NONE)
            {
                try (ShardReader reader = engine.acquireReader();
                     SearchCursor cursor = reader.search(SearchRequest.builder(marked(VALID), left, 3)
                                                                      .maxVisited(maxVisited).build()))
                {
                    long lastToken = Long.MIN_VALUE;
                    while (cursor.next())
                    {
                        lastToken = cursor.token();
                        found.add(lastToken);
                    }
                    if (cursor.isExhausted())
                    {
                        left = TokenIntervals.NONE;
                    }
                    else
                    {
                        assertThat(cursor.visited()).isGreaterThanOrEqualTo(maxVisited);
                        assertThat(cursor.stopToken()).isGreaterThan(lastStop).isGreaterThanOrEqualTo(lastToken);
                        lastStop = cursor.stopToken();
                        left = lastStop >= 100 ? TokenIntervals.NONE : TokenIntervals.of(lastStop + 1, 100);
                    }
                }
            }
            assertThat(found).isEqualTo(matching);
        }
    }

    @Test
    public void testStoppedSearch() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1), replace(2));
        engine.refresh();
        AtomicBoolean stopped = new AtomicBoolean(true);
        try (ShardReader reader = engine.acquireReader())
        {
            SearchRequest request = searchAll(WINDOW).stopped(stopped::get).build();
            try (SearchCursor cursor = reader.search(request))
            {
                assertThatThrownBy(cursor::next).isInstanceOf(OperationStoppedException.class);
            }
            assertThatThrownBy(() -> reader.count(everyDocument(), TokenIntervals.ALL, stopped::get))
            .isInstanceOf(OperationStoppedException.class);

            stopped.set(false);
            assertThat(tokens(reader, request)).containsExactly(1L, 2L);
        }
        assertThat(engine.failure()).isNull();
    }

    private static final FieldDescription OTHER_SORT_KEY = FieldDescription.of("o:1f:q", FieldType.SORT_KEY);

    private static DocumentUpdate sorted(DocumentKey key, String first, String second)
    {
        return replace(key, FieldValue.ofBytes(SORT_KEY, bytes(first)),
                       FieldValue.ofBytes(OTHER_SORT_KEY, bytes(second)));
    }

    private static SortOrder order(boolean descending)
    {
        return SortOrder.of(List.of(descending ? SortOrder.Field.descending(SORT_KEY)
                                               : SortOrder.Field.ascending(SORT_KEY)));
    }

    private static BestEntries best(SortOrder order, int maxEntries, SortPosition after)
    {
        return new BestEntries(order, maxEntries, Long.MAX_VALUE, after);
    }

    private static final QueryDescription SORTABLE = andNot(everyDocument(), marked(RECHECK));

    private static long findBest(ShardReader reader, TokenIntervals intervals, BestEntries best) throws IOException
    {
        return reader.findBest(SORTABLE, SORTABLE, intervals, best, () -> false);
    }

    /**
     * @return the names of the keys of the best entries, separated by spaces
     */
    private static String names(BestEntries best)
    {
        List<String> names = new ArrayList<>();
        for (SortPosition entry : best.entries())
            names.add(new String(entry.key().array(), StandardCharsets.UTF_8));
        return String.join(" ", names);
    }

    private static String names(ShardReader reader, SortOrder order, int maxEntries, SortPosition after)
    throws IOException
    {
        BestEntries best = best(order, maxEntries, after);
        findBest(reader, TokenIntervals.ALL, best);
        return names(best);
    }

    @Test
    public void testBestEntries() throws Exception
    {
        SortOrder ascending = order(false);
        SortOrder descending = order(true);
        SortOrder both = SortOrder.of(List.of(SortOrder.Field.descending(SORT_KEY),
                                              SortOrder.Field.ascending(OTHER_SORT_KEY)));
        ShardEngine engine = create("shard");
        apply(engine, sorted(key(5, "e"), "m", "2"), sorted(key(1, "a"), "m", "9"), sorted(key(9, "gone"), "a", "0"));
        engine.refresh();
        // two keys of one token, and a document replaced by a tombstone
        apply(engine, sorted(key(3, "d"), "m", "2"), sorted(key(3, "c"), "m", "2"), sorted(key(2, "b"), "z", "5"),
              sorted(key(4, "g"), "n", "0"), DocumentUpdate.replace(
                  DocumentDescription.tombstone(key(9, "gone"), List.of(FieldValue.ofBytes(SORT_KEY, bytes("a")),
                                                                        FieldValue.ofBytes(OTHER_SORT_KEY,
                                                                                           bytes("0"))))));
        engine.refresh();
        // two documents without a usable sort key, one of which has one
        apply(engine, sorted(key(7, "f"), "b", "1"), replace(key(8, "none"), FieldValue.mark(RECHECK)),
              replace(key(8, "cut"), FieldValue.mark(RECHECK), FieldValue.ofBytes(SORT_KEY, bytes("a")),
                      FieldValue.ofBytes(OTHER_SORT_KEY, bytes("a"))));
        engine.refresh();
        try (ShardReader reader = engine.acquireReader())
        {
            // ties by ascending token and key in both directions
            assertThat(names(reader, ascending, 10, null)).isEqualTo("f a c d e g b");
            assertThat(names(reader, descending, 10, null)).isEqualTo("b g a c d e f");
            assertThat(names(reader, both, 10, null)).isEqualTo("b g c d e a f");
            assertThat(names(reader, descending, 3, null)).isEqualTo("b g a");

            // after an entry, after a token included, and between the sort keys of the shard
            List<Bytes> m = List.of(bytes("m"));
            List<Bytes> ma = List.of(bytes("ma"));
            assertThat(names(reader, ascending, 2, new SortPosition(m, 3, bytes("c")))).isEqualTo("d e");
            assertThat(names(reader, descending, 9, new SortPosition(m, 3, bytes("c")))).isEqualTo("d e f");
            assertThat(names(reader, ascending, 2, SortPosition.beforeToken(m, 3))).isEqualTo("c d");
            assertThat(names(reader, ascending, 9, SortPosition.beforeToken(ma, 0))).isEqualTo("g b");
            assertThat(names(reader, descending, 9, SortPosition.beforeToken(ma, 0))).isEqualTo("a c d e f");
            assertThat(names(reader, ascending, 9, SortPosition.beforeToken(List.of(bytes("zz")), 0))).isEmpty();

            BestEntries filtered = best(both, 4, null);
            reader.findBest(term(OTHER_SORT_KEY, bytes("2")), SORTABLE, TokenIntervals.of(3, 4), filtered,
                            () -> false);
            assertThat(names(filtered)).isEqualTo("c d");
            assertThat(filtered.isExhausted()).isTrue();
            assertThat(filtered.bound()).isNull();
            assertThat(filtered.entries().get(1))
            .isEqualTo(new SortPosition(List.of(bytes("m"), bytes("2")), 3, bytes("d")));

            BestEntries exact = best(ascending, 7, null);
            findBest(reader, TokenIntervals.ALL, exact);
            assertThat(exact.isExhausted()).isFalse();
            assertThat(exact.bound()).isEqualTo(new SortPosition(List.of(bytes("z")), 2, bytes("b")));

            assertThatThrownBy(() -> reader.findBest(SORTABLE, SORTABLE, TokenIntervals.ALL,
                                                     best(ascending, 1, null), () -> true))
            .isInstanceOf(OperationStoppedException.class);
        }
    }

    /**
     * A document without a sort key that the caller does not name is an error, never an entry that lacks.
     */
    @Test
    public void testBestEntriesNeedSortKeys() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, sorted(key(1, "a"), "m", "1"), sorted(key(2, "b"), "n", "1"));
        engine.refresh();
        // the only document of a segment, then one beside others
        apply(engine, replace(key(3, "other"), FieldValue.ofBytes(OTHER_SORT_KEY, bytes("1"))));
        engine.refresh();
        apply(engine, sorted(key(4, "d"), "o", "1"), replace(key(5, "none"), FieldValue.mark(RECHECK)));
        engine.refresh();
        try (ShardReader reader = engine.acquireReader())
        {
            for (long token : new long[]{ 3, 5 })
            {
                assertThatThrownBy(() -> reader.findBest(everyDocument(), everyDocument(), TokenIntervals.of(token, token),
                                                         best(order(false), 10, null), () -> false))
                .isInstanceOf(MissingSortKeyException.class).hasMessageContaining(SORT_KEY.toString());
            }
            // also when others fill the entries, or are all that is after the start
            for (boolean isDescending : new boolean[]{ false, true })
            {
                for (SortPosition after : new SortPosition[]{ null, SortPosition.beforeToken(List.of(bytes("n")), 0) })
                {
                    assertThatThrownBy(() -> reader.findBest(everyDocument(), everyDocument(), TokenIntervals.ALL,
                                                             best(order(isDescending), 1, after), () -> false))
                    .isInstanceOf(MissingSortKeyException.class);
                }
            }
            // a document that does not match needs none
            BestEntries best = best(order(false), 10, null);
            reader.findBest(term(SORT_KEY, bytes("m")), everyDocument(), TokenIntervals.ALL, best, () -> false);
            assertThat(names(best)).isEqualTo("a");
        }
    }

    @Test
    public void testBestEntriesOfSeveralShards() throws Exception
    {
        ShardEngine one = create("one");
        ShardEngine other = create("other");
        apply(one, sorted(key(1, "a"), "1", ""), sorted(key(2, "b"), "4", ""), sorted(key(3, "c"), "3", ""));
        apply(other, sorted(key(4, "d"), "3", ""), sorted(key(5, "e"), "5", ""), sorted(key(6, "f"), "2", ""));
        one.refresh();
        other.refresh();
        try (ShardReader first = one.acquireReader(); ShardReader second = other.acquireReader())
        {
            BestEntries best = best(order(true), 3, null);
            findBest(first, TokenIntervals.of(1, 3), best);
            assertThat(names(best)).isEqualTo("b c a");
            findBest(second, TokenIntervals.of(4, 6), best);
            assertThat(names(best)).isEqualTo("e b c");
        }
    }

    /**
     * Documents with the sort key and the token of the last entry are compared by key, across refreshes too.
     */
    @Test
    public void testBestEntriesOfOneSortKeyAndToken() throws Exception
    {
        ShardEngine engine = create("shard");
        for (String name : List.of("d", "b", "c", "a", "e"))
        {
            apply(engine, sorted(key(3, name), "m", ""));
            engine.refresh();
        }
        try (ShardReader reader = engine.acquireReader())
        {
            for (boolean descending : new boolean[]{ false, true })
            {
                assertThat(names(reader, order(descending), 1, null)).isEqualTo("a");
                assertThat(names(reader, order(descending), 2, new SortPosition(List.of(bytes("m")), 3, bytes("b"))))
                .isEqualTo("c d");
            }
        }
    }

    /**
     * More of them than are read at once, written from the last to the first.
     */
    @Test
    public void testPagesInsideOneSortKeyAndToken() throws Exception
    {
        ShardEngine engine = create("shard");
        List<DocumentUpdate> updates = new ArrayList<>();
        List<String> expected = new ArrayList<>();
        for (int i = 139; i >= 0; i--)
        {
            String name = String.format("%03d", i);
            updates.add(sorted(key(3, name), "m", ""));
            expected.add(0, name);
        }
        engine.apply(updates);
        engine.refresh();
        try (ShardReader reader = engine.acquireReader())
        {
            for (boolean descending : new boolean[]{ false, true })
            {
                List<String> names = new ArrayList<>();
                SortPosition after = null;
                BestEntries best;
                do
                {
                    best = best(order(descending), 5, after);
                    findBest(reader, TokenIntervals.ALL, best);
                    for (SortPosition entry : best.entries())
                        names.add(new String(entry.key().array(), StandardCharsets.UTF_8));
                    after = best.bound();
                }
                while (!best.isExhausted());
                assertThat(names).isEqualTo(expected);
            }
        }
    }

    private static DocumentKey keyOf(int id, int length)
    {
        String name = String.format("%04d", id);
        return key(id / 3, name + "x".repeat(length));
    }

    /**
     * Keys of 1 to 3,000 bytes: every page has at least one entry, no more bytes than allowed beyond it, and the pages
     * are all the documents in order.
     */
    @Test
    public void testBestEntriesUpToABytesLimit() throws Exception
    {
        Random random = new Random(11);
        List<ShardReader> readers = new ArrayList<>();
        List<SortPosition> all = new ArrayList<>();
        try
        {
            for (int shard = 0; shard < 2; shard++)
            {
                ShardEngine engine = create("shard" + shard);
                for (int i = 0; i < 120; i++)
                {
                    DocumentKey key = keyOf(1000 * shard + i, random.nextInt(4) == 0 ? random.nextInt(3000) : 1);
                    String value = "v" + random.nextInt(9);
                    apply(engine, sorted(key, value, ""));
                    all.add(new SortPosition(List.of(bytes(value)), key.token(), key.key()));
                    if (i % 30 == 29)
                        engine.refresh();
                }
                readers.add(engine.acquireReader());
            }
            for (long maxBytes : new long[]{ 1, 600, 2_000, 10_000, 100_000, Long.MAX_VALUE })
            {
                SortOrder order = order(maxBytes % 3 == 1);
                all.sort(order);
                List<SortPosition> pages = new ArrayList<>();
                BestEntries best;
                do
                {
                    best = new BestEntries(order, 50, maxBytes, pages.isEmpty() ? null : pages.get(pages.size() - 1));
                    for (ShardReader reader : readers)
                        findBest(reader, TokenIntervals.ALL, best);
                    long bytes = 0;
                    for (SortPosition entry : best.entries())
                        bytes += entry.bytes();
                    if (best.entries().size() != 1)
                        assertThat(bytes).isLessThanOrEqualTo(maxBytes);
                    assertThat(best.isExhausted() || !best.entries().isEmpty()).isTrue();
                    pages.addAll(best.entries());
                }
                while (!best.isExhausted());
                assertThat(pages).as("pages of %d bytes", maxBytes).isEqualTo(all);
            }
        }
        finally
        {
            for (ShardReader reader : readers)
                reader.close();
        }
    }

    /**
     * Each page from a new view, with documents written again, refreshes and merges in between.
     */
    @Test
    public void testBestEntriesInPagesOfSeveralViews() throws Exception
    {
        for (int seed = 0; seed < 6; seed++)
        {
            Random random = new Random(seed);
            SortOrder order = order(seed % 2 == 0);
            ShardEngine engine = create("shard" + seed);
            List<DocumentUpdate> updates = new ArrayList<>();
            List<SortPosition> expected = new ArrayList<>();
            for (int i = 0; i < 200; i++)
            {
                DocumentKey key = keyOf(i, 1);
                String value = "v" + random.nextInt(6);
                updates.add(sorted(key, value, ""));
                expected.add(new SortPosition(List.of(bytes(value)), key.token(), key.key()));
                apply(engine, updates.get(i));
                if (i % 40 == 0)
                    engine.refresh();
            }
            engine.refresh();
            expected.sort(order);
            List<SortPosition> pages = new ArrayList<>();
            BestEntries best;
            do
            {
                best = best(order, 1 + random.nextInt(40), pages.isEmpty() ? null : pages.get(pages.size() - 1));
                try (ShardReader reader = engine.acquireReader())
                {
                    findBest(reader, TokenIntervals.ALL, best);
                }
                pages.addAll(best.entries());
                for (int i = 0; i < 20; i++)
                    apply(engine, updates.get(random.nextInt(updates.size())));
                if (random.nextInt(3) == 0)
                    engine.expungeDeletes(() -> false);
                engine.refresh();
            }
            while (!best.isExhausted());
            assertThat(pages).as("seed %d", seed).isEqualTo(expected);
        }
    }

    /**
     * Three threads read four shards into one instance.
     */
    @Test
    public void testBestEntriesOfSeveralThreads() throws Exception
    {
        Random random = new Random(5);
        List<ShardReader> readers = new ArrayList<>();
        List<SortPosition> all = new ArrayList<>();
        ExecutorService threads = Executors.newFixedThreadPool(3);
        try
        {
            for (int shard = 0; shard < 4; shard++)
            {
                ShardEngine engine = create("shard" + shard);
                List<DocumentUpdate> updates = new ArrayList<>();
                for (int i = 0; i < 300; i++)
                {
                    DocumentKey key = keyOf(1000 * shard + i, 1);
                    String value = "v" + random.nextInt(40);
                    updates.add(sorted(key, value, ""));
                    all.add(new SortPosition(List.of(bytes(value)), key.token(), key.key()));
                }
                apply(engine, updates.toArray(new DocumentUpdate[0]));
                engine.refresh();
                readers.add(engine.acquireReader());
            }
            for (int round = 0; round < 300; round++)
            {
                SortOrder order = order(round % 2 == 0);
                BestEntries best = best(order, 1 + random.nextInt(200), null);
                List<Future<?>> reads = new ArrayList<>();
                for (ShardReader reader : readers)
                    reads.add(threads.submit(() -> findBest(reader, TokenIntervals.ALL, best)));
                for (Future<?> read : reads)
                    read.get(1, TimeUnit.MINUTES);
                all.sort(order);
                assertThat(best.entries()).as("round %d", round).isEqualTo(all.subList(0, best.maxEntries()));
            }
        }
        finally
        {
            threads.shutdown();
            for (ShardReader reader : readers)
                reader.close();
        }
    }

    @Test
    public void testLookup() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1, version("a"), FieldValue.ofLong(EXPIRATION, 12),
                              FieldValue.ofBytes(SORT_KEY, bytes("k")), FieldValue.ofLong(LONG, 3)));
        engine.refresh();
        try (ShardReader reader = engine.acquireReader())
        {
            assertThat(reader.lookup(key(2))).isNull();
            StoredDocument document = reader.lookup(key(1));
            assertThat(document.token()).isEqualTo(1);
            assertThat(document.key()).isEqualTo(key(1).key());
            assertThat(document.longValue(EXPIRATION)).isEqualTo(12);
            assertThat(document.longValue(FieldDescription.TOKEN)).isEqualTo(1);
            assertThat(document.bytesValue(SORT_KEY)).isEqualTo(bytes("k"));
            assertThat(document.hasValue(RECHECK)).isFalse();
            assertThat(document.hasValue(VECTOR_ID)).isFalse();
            assertThatThrownBy(() -> document.longValue(VECTOR_ID)).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> document.longValue(LONG)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> document.hasValue(LONG)).isInstanceOf(IllegalArgumentException.class);
        }
    }

    /** One value of every field type, those of fields that only later features read included. */
    static DocumentUpdate documentWithEveryFieldType(long token)
    {
        return replace(token,
                       version("v"),
                       FieldValue.ofLong(EXPIRATION, Long.MAX_VALUE),
                       FieldValue.mark(VALID),
                       FieldValue.ofBytes(CUT, bytes("cut")),
                       FieldValue.ofBytes(ANY, bytes("any1")),
                       FieldValue.ofBytes(ANY, bytes("any2")),
                       FieldValue.ofBytes(ANY_NUMBER, point(1, 5)),
                       FieldValue.ofBytes(ANY_NUMBER, point(2, 50)),
                       FieldValue.ofBytes(STRING, bytes("m")),
                       FieldValue.ofDouble(DOUBLE, 1.5),
                       FieldValue.ofLong(LONG, 1L << 60),
                       FieldValue.ofBoolean(BOOLEAN, true),
                       FieldValue.ofBytes(ELEMENT, bytes("e1")),
                       FieldValue.ofBytes(ELEMENT, bytes("e2")),
                       FieldValue.ofLong(LENGTH, 2),
                       FieldValue.ofBytes(SORT_KEY, bytes("sort")),
                       FieldValue.ofDouble(NUMBERS, 1.5),
                       FieldValue.ofDouble(NUMBERS, -2),
                       FieldValue.ofLong(DATES, 10),
                       FieldValue.ofLong(DATES, 11),
                       FieldValue.ofBytes(SCALARS, bytes("s1")),
                       FieldValue.ofBytes(SCALARS, bytes("s2")),
                       FieldValue.ofTokens(TEXT, List.of(new TextToken(bytes("red"), 1),
                                                         new TextToken(bytes("scarlet"), 0),
                                                         new TextToken(bytes("shoe"), 101))),
                       FieldValue.ofTokens(TEXT_OF_PATH, List.of(new TextToken(bytes("1red"), 1))),
                       FieldValue.ofLong(VECTOR_ID, 7),
                       FieldValue.ofLong(VECTOR_HASH, 70));
    }

    private static Bytes point(long prefix, long value)
    {
        return Bytes.wrap(ByteBuffer.allocate(FieldType.POINT_LENGTH).putLong(prefix).putLong(value).array());
    }

    private void assertMatches(ShardReader reader, QueryDescription query, Long... expected) throws IOException
    {
        assertThat(tokens(reader, query)).as(query.toString()).containsExactly(expected);
        assertThat(reader.count(query, TokenIntervals.ALL, () -> false)).as("count of " + query)
                                                                        .isEqualTo(expected.length);
    }

    /**
     * A range whose bounds are thousands of bytes long.
     */
    @Test
    public void testRangesOfLongBounds() throws Exception
    {
        ShardEngine engine = create("shard");
        String prefix = "p".repeat(3000);
        List<DocumentUpdate> updates = new ArrayList<>();
        for (long token = 0; token < 4; token++)
        {
            Bytes value = bytes(prefix + token);
            updates.add(replace(token, FieldValue.ofBytes(STRING, value), FieldValue.ofBytes(ANY, value)));
        }
        apply(engine, updates.toArray(new DocumentUpdate[0]));
        engine.refresh();
        try (ShardReader reader = engine.acquireReader())
        {
            for (FieldDescription field : List.of(STRING, ANY))
            {
                assertMatches(reader, termRange(field, bytes(prefix + 1), true, bytes(prefix + 2), true), 1L, 2L);
                assertMatches(reader, termRange(field, bytes(prefix + 1), false, bytes(prefix + 3), false), 2L);
                assertMatches(reader, termRange(field, bytes(prefix), false, null, false), 0L, 1L, 2L, 3L);
                assertMatches(reader, termRange(field, null, false, bytes(prefix + 0), true), 0L);
                assertMatches(reader, termRange(field, bytes(prefix + 2), true, bytes(prefix + 1), true));
            }
        }
    }

    @Test
    public void testEstimates() throws Exception
    {
        ShardEngine engine = create("shard");
        List<DocumentUpdate> updates = new ArrayList<>();
        for (long token = 0; token < 10; token++)
        {
            FieldValue one = FieldValue.ofBytes(ANY, bytes(token < 3 ? "few" : "many"));
            FieldValue other = FieldValue.ofBytes(STRING, bytes(token < 6 ? "a" : "b"));
            updates.add(token == 9 ? tombstone(token, one, other) : replace(token, one, other));
        }
        assertThat(engine.apply(updates).rejections()).isEmpty();
        engine.refresh();
        engine.expungeDeletes(() -> false);
        engine.refresh();
        QueryDescription few = term(ANY, bytes("few"));
        QueryDescription many = term(ANY, bytes("many"));
        QueryDescription a = term(STRING, bytes("a"));
        try (ShardReader reader = engine.acquireReader())
        {
            assertThat(reader.documents()).isEqualTo(10);
            assertThat(reader.estimateMatches(few)).isEqualTo(3);
            // the tombstone is counted
            assertThat(reader.estimateMatches(many)).isEqualTo(7);
            assertThat(reader.estimateMatches(terms(STRING, List.of(bytes("a"), bytes("b"))))).isEqualTo(10);
            assertThat(reader.estimateMatches(term(ANY, bytes("none")))).isZero();
            assertThat(reader.estimateMatches(everyDocument())).isEqualTo(10);
            assertThat(reader.estimateMatches(noDocument())).isZero();
            assertThat(reader.estimateMatches(and(List.of(many, a, few)))).isEqualTo(3);
            assertThat(reader.estimateMatches(or(List.of(few, a)))).isEqualTo(9);
            assertThat(reader.estimateMatches(or(List.of(many, a)))).isEqualTo(10);
            assertThat(reader.estimateMatches(andNot(many, few))).isEqualTo(7);
            assertThat(reader.estimateMatches(andNot(everyDocument(), few))).isEqualTo(10);
            assertThat(reader.estimateMatches(and(List.of(many, noDocument())))).isZero();
        }
    }

    @Test
    public void testEstimatesOfAFieldWithSeveralValues() throws Exception
    {
        ShardEngine engine = create("shard");
        List<DocumentUpdate> updates = new ArrayList<>();
        for (long token = 0; token < 10; token++)
        {
            FieldValue everywhere = FieldValue.ofBytes(ELEMENT, bytes("c"));
            updates.add(token < 4 ? replace(token, FieldValue.ofBytes(ELEMENT, bytes("a")),
                                            FieldValue.ofBytes(ELEMENT, bytes("b")), everywhere)
                                  : replace(token, everywhere));
        }
        assertThat(engine.apply(updates).rejections()).isEmpty();
        engine.refresh();
        try (ShardReader reader = engine.acquireReader())
        {
            QueryDescription both = terms(ELEMENT, List.of(bytes("a"), bytes("b")));
            assertThat(reader.estimateMatches(term(ELEMENT, bytes("a")))).isEqualTo(4);
            assertThat(reader.estimateMatches(both)).isEqualTo(8);
            assertThat(reader.estimateMatches(terms(ELEMENT, List.of(bytes("a"), bytes("c"))))).isEqualTo(10);
            assertThat(reader.estimateMatches(or(List.of(both, both)))).isEqualTo(10);
            assertMatches(reader, both, 0L, 1L, 2L, 3L);
        }
    }

    @Test
    public void testMedianToken() throws Exception
    {
        ShardEngine engine = create("shard");
        // two segments of different sizes that do not overlap, and a third one in between
        for (long token = 0; token < 60; token++)
            apply(engine, replace(token));
        engine.refresh();
        for (long token = 1000; token < 1100; token++)
            apply(engine, token % 2 == 0 ? replace(token) : tombstone(token));
        engine.refresh();
        for (long token = 500; token < 540; token++)
            apply(engine, replace(token));
        engine.refresh();
        try (ShardReader reader = engine.acquireReader())
        {
            assertMedian(reader, TokenIntervals.ALL);
            assertMedian(reader, TokenIntervals.of(500, 1050));
            assertThat(reader.medianToken(TokenIntervals.of(1005, 1005))).hasValue(1005);
            assertThat(reader.medianToken(TokenIntervals.of(100, 200))).isEmpty();
            assertThat(reader.medianToken(TokenIntervals.NONE)).isEmpty();
        }

        // what the split left out takes space, and is not in the slice of the part
        engine.commit(() -> data("first"));
        guard.decision = task -> false;
        ShardEngine high = closeAtEnd(engine.split(List.of(part("high", 1000, 1099))).get(0));
        try (ShardReader reader = high.acquireReader())
        {
            assertMedian(reader, TokenIntervals.of(1000, 1099));
        }
    }

    private static void assertMedian(ShardReader reader, TokenIntervals intervals) throws IOException
    {
        long median = reader.medianToken(intervals).getAsLong();
        SearchRequest request = SearchRequest.builder(everyDocument(), intervals, WINDOW).withTombstones().build();
        List<Long> all = tokens(reader, request);
        assertThat(intervals.contains(median)).isTrue();
        assertThat(all.stream().filter(token -> token <= median).count()).isGreaterThanOrEqualTo(all.size() / 5);
        assertThat(all.stream().filter(token -> token >= median).count()).isGreaterThanOrEqualTo(all.size() / 5);
    }

    @Test
    public void testClosedReaderAndCursor() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1));
        engine.refresh();
        ShardReader other = engine.acquireReader();
        ShardReader reader = engine.acquireReader();
        StoredDocument document = reader.lookup(key(1));
        SearchCursor cursor = reader.search(searchAll(WINDOW).build());
        assertThat(cursor.next()).isTrue();
        cursor.close();
        cursor.close();
        assertThatThrownBy(cursor::next).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(cursor::token).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(cursor::visited).isInstanceOf(IllegalStateException.class);

        reader.close();
        reader.close();
        assertThatThrownBy(document::token).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> reader.lookup(key(1))).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> reader.search(searchAll(WINDOW).build())).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> reader.count(everyDocument(), TokenIntervals.ALL, () -> false))
        .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> reader.estimateMatches(everyDocument())).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> reader.medianToken(TokenIntervals.ALL)).isInstanceOf(IllegalStateException.class);

        // the second close has released nothing of this one
        apply(engine, DocumentUpdate.remove(key(1)));
        engine.refresh();
        assertThat(tokens(other)).containsExactly(1L);
        other.close();
    }

    @Test
    public void testReaderUsedByTwoThreads() throws Exception
    {
        ShardEngine engine = create("shard");
        for (long token = 0; token < 200; token++)
            apply(engine, replace(token, version("v" + token)));
        engine.refresh();
        ExecutorService executor = Executors.newFixedThreadPool(2);
        CountDownLatch both = new CountDownLatch(2);
        try (ShardReader reader = engine.acquireReader())
        {
            List<Future<List<Long>>> results = new ArrayList<>();
            for (int thread = 0; thread < 2; thread++)
            {
                results.add(executor.submit(() -> {
                    both.countDown();
                    both.await();
                    for (long token = 0; token < 200; token++)
                        assertThat(storedVersion(reader, key(token))).isEqualTo(bytes("v" + token));
                    return tokens(reader);
                }));
            }
            for (Future<List<Long>> result : results)
                assertThat(result.get()).hasSize(200).isSorted();
        }
        finally
        {
            executor.shutdown();
        }
    }

    @Test
    public void testQueriesOnEveryFieldType() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, documentWithEveryFieldType(1), replace(2, FieldValue.mark(RECHECK)),
              tombstone(3, FieldValue.mark(VALID)));
        engine.commit(() -> data("first"));
        engine.close();
        try (ShardReader reader = open("shard").acquireReader())
        {
            assertMatches(reader, everyDocument(), 1L, 2L);
            assertMatches(reader, noDocument());

            assertMatches(reader, marked(VALID), 1L);
            assertMatches(reader, term(FieldDescription.KEY, key(1).term()), 1L);
            assertMatches(reader, terms(CUT, List.of(bytes("cut"), bytes("other"))), 1L);
            assertMatches(reader, term(ANY, bytes("any2")), 1L);
            assertMatches(reader, terms(ANY, List.of(bytes("any"), bytes("any3"))));
            assertMatches(reader, terms(STRING, List.of(bytes("m"), bytes("z"))), 1L);
            assertMatches(reader, term(ELEMENT, bytes("e2")), 1L);
            assertMatches(reader, term(BOOLEAN, FieldValue.ONE), 1L);
            assertMatches(reader, term(BOOLEAN, FieldValue.ZERO));
            assertMatches(reader, term(SORT_KEY, bytes("sort")), 1L);
            assertMatches(reader, and(List.of(terms(TEXT, List.of(bytes("scarlet"), bytes("blue"))),
                                              term(TEXT, bytes("shoe")))), 1L);
            assertMatches(reader, term(TEXT_OF_PATH, bytes("1red")), 1L);

            assertMatches(reader, termRange(STRING, bytes("m"), true, bytes("m"), true), 1L);
            assertMatches(reader, termRange(STRING, bytes("m"), false, null, false));
            assertMatches(reader, termRange(STRING, null, false, bytes("m"), false));
            assertMatches(reader, termRange(STRING, bytes("a"), false, bytes("n"), false), 1L);
            assertMatches(reader, termRange(STRING, null, false, null, false), 1L);
            assertMatches(reader, termRange(STRING, bytes("z"), true, bytes("a"), true));
            assertMatches(reader, termRange(ANY, bytes("any1"), false, bytes("any3"), false), 1L);
            assertMatches(reader, termRange(BOOLEAN, FieldValue.ZERO, false, null, false), 1L);

            assertMatches(reader, longs(LONG, List.of(5L, 1L << 60)), 1L);
            assertMatches(reader, longs(LONG, List.of((1L << 60) + 1)));
            assertMatches(reader, longRange(LONG, Long.MIN_VALUE, (1L << 60) - 1));
            assertMatches(reader, longRange(LENGTH, 2, 2), 1L);
            assertMatches(reader, longs(LENGTH, List.of(1L, 3L)));
            assertMatches(reader, longRange(EXPIRATION, 1000, Long.MAX_VALUE), 1L);
            assertMatches(reader, longRange(EXPIRATION, 5, 4));
            assertMatches(reader, longRange(FieldDescription.TOKEN, 2, 9), 2L);

            assertMatches(reader, doubles(DOUBLE, List.of(1.5, 2.5)), 1L);
            assertMatches(reader, doubleRange(DOUBLE, Double.NEGATIVE_INFINITY, 1.5), 1L);
            assertMatches(reader, doubleRange(DOUBLE, Math.nextUp(1.5), Double.POSITIVE_INFINITY));
            assertMatches(reader, doubleRange(DOUBLE, 2, 1));

            assertMatches(reader, pointRange(ANY_NUMBER, point(1, 5), point(1, 9)), 1L);
            assertMatches(reader, pointRange(ANY_NUMBER, point(1, 6), point(1, 100)));
        }
    }

    @Test
    public void testPointsAndTermsAreOrderedAsUnsignedBytes() throws Exception
    {
        ShardEngine engine = create("shard");
        Bytes high = Bytes.wrap((byte) 0x80);
        apply(engine, replace(1, FieldValue.ofBytes(ANY_NUMBER, point(-1, 0)), FieldValue.ofBytes(STRING, high)));
        engine.refresh();
        try (ShardReader reader = engine.acquireReader())
        {
            assertMatches(reader, pointRange(ANY_NUMBER, point(1, 0), point(-1, -1)), 1L);
            assertMatches(reader, termRange(STRING, Bytes.wrap((byte) 0x7f), true, null, false), 1L);
        }
    }

    @Test
    public void testRangesOnValuesOfSeveralDocuments() throws Exception
    {
        ShardEngine engine = create("shard");
        double[] doubles = { -Double.MAX_VALUE, -1, 0d, Double.MIN_VALUE, 1, Double.MAX_VALUE, -0d };
        for (int i = 0; i < doubles.length; i++)
            apply(engine, replace(i, FieldValue.ofDouble(DOUBLE, doubles[i])));
        engine.refresh();
        try (ShardReader reader = engine.acquireReader())
        {
            assertMatches(reader, doubleRange(DOUBLE, Double.NEGATIVE_INFINITY, Math.nextDown(0d)), 0L, 1L);
            assertMatches(reader, doubleRange(DOUBLE, -0d, -0d), 6L);
            assertMatches(reader, doubleRange(DOUBLE, 0d, 0d), 2L);
            assertMatches(reader, doubles(DOUBLE, List.of(-0d)), 6L);
            assertMatches(reader, doubles(DOUBLE, List.of(0d, 5d)), 2L);
            assertMatches(reader, doubles(DOUBLE, List.of(0d, -0d)), 2L, 6L);
            assertMatches(reader, doubleRange(DOUBLE, Math.nextUp(0d), Double.POSITIVE_INFINITY), 3L, 4L, 5L);
            assertMatches(reader, doubleRange(DOUBLE, -1, 1), 1L, 2L, 3L, 4L, 6L);
        }
    }

    @Test
    public void testCompoundQueries() throws Exception
    {
        ShardEngine engine = create("shard");
        QueryDescription[] has = new QueryDescription[3];
        for (int i = 0; i < has.length; i++)
            has[i] = term(ANY, bytes("term" + i));
        // the document with token t has the term i when the bit i of t is set
        for (long token = 0; token < 8; token++)
        {
            List<FieldValue> values = new ArrayList<>();
            for (int i = 0; i < has.length; i++)
            {
                if ((token & 1 << i) != 0)
                    values.add(FieldValue.ofBytes(ANY, bytes("term" + i)));
            }
            apply(engine, replace(token, values.toArray(new FieldValue[0])));
        }
        engine.refresh();
        try (ShardReader reader = engine.acquireReader())
        {
            assertMatches(reader, and(List.of(has[0], has[1])), 3L, 7L);
            assertMatches(reader, or(List.of(has[0], has[1])), 1L, 2L, 3L, 5L, 6L, 7L);
            assertMatches(reader, andNot(has[0], has[1]), 1L, 5L);
            assertMatches(reader, andNot(everyDocument(), or(List.of(has[0], has[1]))), 0L, 4L);
            assertMatches(reader, and(List.of(andNot(everyDocument(), has[0]), andNot(everyDocument(), has[1]))),
                          0L, 4L);
            assertMatches(reader, or(List.of(and(List.of(has[0], has[2])), andNot(has[1], has[2]))), 2L, 3L, 5L, 7L);
            assertMatches(reader, or(List.of(noDocument(), has[2])), 4L, 5L, 6L, 7L);
            assertMatches(reader, andNot(has[2], noDocument()), 4L, 5L, 6L, 7L);
            assertMatches(reader, and(List.of(noDocument(), has[2])));
        }
    }

    @Test
    public void testLargeQuery() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1, FieldValue.ofBytes(ANY, bytes("term5"))), replace(2));
        engine.refresh();
        List<QueryDescription> terms = new ArrayList<>();
        for (int i = 0; i < QueryDescription.MAX_CLAUSES; i++)
            terms.add(term(ANY, bytes("term" + i)));
        try (ShardReader reader = engine.acquireReader())
        {
            assertMatches(reader, or(terms), 1L);
            assertMatches(reader, or(List.of(or(terms), or(terms), noDocument())), 1L);
            assertMatches(reader, and(List.of(or(terms), or(terms))), 1L);
            assertMatches(reader, and(terms));
        }

        // the limit is on one conjunction or disjunction, for deletions too
        List<QueryDescription> others = new ArrayList<>();
        for (int i = 0; i < QueryDescription.MAX_CLAUSES; i++)
            others.add(term(STRING, bytes("term" + i)));
        engine.deleteMatching(or(List.of(or(others), or(terms))));
        engine.refresh();
        engine.commit(() -> data("first"));
        assertThat(engine.failure()).isNull();
        assertThat(tokens(engine)).containsExactly(2L);
    }

    @Test
    public void testDeleteTokens() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1), replace(2), tombstone(3), replace(4), replace(5));
        engine.refresh();
        apply(engine, replace(6), replace(7));
        engine.deleteTokens(TokenIntervals.of(List.of(new TokenIntervals.Interval(2, 3),
                                                      new TokenIntervals.Interval(6, 6))));
        apply(engine, replace(2));
        assertThat(tokens(engine)).containsExactly(1L, 2L, 4L, 5L);
        engine.refresh();
        try (ShardReader reader = engine.acquireReader())
        {
            assertThat(tokensWithTombstones(reader)).containsExactly(1L, 2L, 4L, 5L, 7L);
        }
        engine.close();
        assertThat(committedTokens("shard")).isEmpty();
    }

    @Test
    public void testDeleteMatching() throws Exception
    {
        ShardEngine engine = create("shard");
        // two that can be purged, a tombstone and a document, and one for each part of the condition that does not hold
        apply(engine, tombstone(1, purgeable(5, 5, 0)), replace(2, purgeable(5, 5, 7)),
              tombstone(3, purgeable(50, 5, 0)), tombstone(4, purgeable(5, 50, 0)), tombstone(5, purgeable(5, 5, 9)),
              replace(6), replace(7, purgeable(5, 5, 0)));
        engine.commit(() -> data("first"));
        engine.refresh();
        // a newer document is judged by its own fields
        apply(engine, replace(7, purgeable(50, 50, 0)));

        QueryDescription ended = or(List.of(longRange(EPOCH, 0, 3), longs(EPOCH, List.of(7L))));
        long sequence = engine.deleteMatching(and(List.of(longRange(EXPIRATION, Long.MIN_VALUE, 10),
                                                          longRange(PURGE_BASE, Long.MIN_VALUE, 10),
                                                          ended)));
        apply(engine, tombstone(2, purgeable(5, 5, 0)));
        try (ShardReader reader = engine.acquireReader())
        {
            assertThat(tokensWithTombstones(reader)).containsExactly(1L, 2L, 3L, 4L, 5L, 6L, 7L);
        }
        engine.refresh();
        try (ShardReader reader = engine.acquireReader())
        {
            assertThat(tokensWithTombstones(reader)).containsExactly(2L, 3L, 4L, 5L, 6L, 7L);
            assertThat(reader.lookup(key(2)).isTombstone()).isTrue();
            assertThat(reader.lookup(key(1))).isNull();
        }
        assertThat(engine.commit(() -> data("second"))).isGreaterThanOrEqualTo(sequence);
    }

    @Test
    public void testRemovalOfATombstoneAlone() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, tombstone(1, purgeable(5, 5, 0)), tombstone(2), tombstone(3), replace(4));
        engine.refresh();
        engine.deleteMatching(longRange(EXPIRATION, 0, 10));
        assertThat(engine.refresh()).isTrue();
        assertWithTombstones(engine, 2L, 3L, 4L);
        apply(engine, DocumentUpdate.remove(key(2)));
        assertThat(engine.refresh()).isTrue();
        assertWithTombstones(engine, 3L, 4L);
        assertThat(engine.statistics().tombstones()).isEqualTo(1);
        engine.commit(() -> data("first"));
        engine.deleteTokens(TokenIntervals.of(3, 3));
        engine.commit(() -> data("second"));
        engine.close();
        assertWithTombstones(open("shard"), 4L);
    }

    private static void assertWithTombstones(ShardEngine engine, Long... expected) throws IOException
    {
        try (ShardReader reader = engine.acquireReader())
        {
            assertThat(tokensWithTombstones(reader)).containsExactly(expected);
        }
    }

    private static FieldValue[] purgeable(long expiration, long purgeBase, long epoch)
    {
        return new FieldValue[]{ FieldValue.ofLong(EXPIRATION, expiration),
                                 FieldValue.ofLong(PURGE_BASE, purgeBase),
                                 FieldValue.ofLong(EPOCH, epoch) };
    }

    @Test
    public void testStatistics() throws Exception
    {
        ShardEngine engine = create("shard");
        ShardStatistics empty = engine.statistics();
        assertThat(empty.liveDocuments()).isZero();
        assertThat(empty.heldDocuments()).isZero();
        assertThat(empty.segments()).isZero();
        assertThat(empty.backlogSegments()).isZero();
        assertThat(empty.bufferedBytes()).isZero();

        apply(engine, replace(1, version("a")), replace(2), tombstone(3));
        ShardStatistics buffered = engine.statistics();
        assertThat(buffered.liveDocuments()).isZero();
        assertThat(buffered.heldDocuments()).isEqualTo(3);
        assertThat(buffered.bufferedBytes()).isPositive();

        engine.refresh();
        ShardStatistics refreshed = engine.statistics();
        assertThat(refreshed.liveDocuments()).isEqualTo(2);
        assertThat(refreshed.tombstones()).isEqualTo(1);
        assertThat(refreshed.removedDocuments()).isZero();
        assertThat(refreshed.bufferedBytes()).isZero();
        assertThat(refreshed.segments()).isEqualTo(1);
        assertThat(refreshed.diskBytes()).isPositive();
        assertThat(refreshed.readerStateBytes()).isPositive();
        assertThat(refreshed.documentLimit()).isGreaterThan(1_000_000_000L);
        // the merge policy allows one segment
        assertThat(refreshed.backlogSegments()).isZero();
        assertThat(refreshed.backlogBytes()).isZero();

        guard.decision = task -> false;
        apply(engine, replace(1, version("b")), DocumentUpdate.remove(key(2)));
        engine.refresh();
        assertThat(engine.statistics().liveDocuments()).isEqualTo(1);
        assertThat(engine.statistics().removedDocuments()).isEqualTo(2);
        assertThat(engine.statistics().heldDocuments()).isEqualTo(4);
        assertThat(engine.statistics().liveDocsBytes()).isPositive();

        guard.decision = task -> true;
        engine.expungeDeletes(() -> false);
        engine.refresh();
        assertThat(engine.statistics().removedDocuments()).isZero();
        assertThat(engine.statistics().heldDocuments()).isEqualTo(2);

        engine.commit(() -> data("first"));
        engine.close();
        assertThat(engine.statistics().liveDocuments()).isEqualTo(1);
        ShardStatistics opened = open("shard").statistics();
        assertThat(opened.liveDocuments()).isEqualTo(1);
        assertThat(opened.tombstones()).isEqualTo(1);
    }

    @Test(timeout = 60_000)
    public void testBacklogIsTheExcessOverWhatTheMergePolicyAllows() throws Exception
    {
        guard.decision = task -> false;
        ShardEngine engine = create("shard");
        for (long token = 0; token < 12; token++)
        {
            apply(engine, replace(token));
            engine.refresh();
        }
        ShardStatistics statistics = engine.statistics();
        assertThat(statistics.segments()).isEqualTo(12);
        // ten small segments are allowed whatever their bytes; the backlog counts the smallest of the others
        assertThat(statistics.backlogSegments()).isEqualTo(2);
        assertThat(statistics.backlogBytes()).isPositive().isLessThan(statistics.diskBytes() / 5);

        // a change of the setting reaches the open engine: no segment is below half of the maximum any more
        maxSegmentBytes = 2;
        assertThat(engine.statistics().backlogSegments()).isZero();
        assertThat(engine.statistics().backlogBytes()).isZero();
        maxSegmentBytes = 5L << 30;

        guard.decision = task -> true;
        engine.maybeMerge();
        awaitMerges(engine);
        engine.refresh();
        assertThat(engine.statistics().segments()).isLessThan(12);
        assertThat(engine.statistics().backlogSegments()).isZero();
        assertThat(tokens(engine)).hasSize(12);
    }

    @Test
    public void testStatisticsAfterChangesOfTheWholeShard() throws Exception
    {
        ShardEngine other = create("other");
        apply(other, replace(1, version("a")), tombstone(2));
        other.commit(() -> data("other"));
        other.close();
        ShardEngine engine = create("shard");
        engine.addShards(List.of(directory("other")));
        engine.refresh();
        assertThat(engine.statistics().segments()).isEqualTo(1);
        assertThat(engine.statistics().diskBytes()).isPositive();
        assertThat(engine.statistics().heldDocuments()).isEqualTo(2);
        assertThat(engine.statistics().tombstones()).isEqualTo(1);

        apply(engine, replace(3));
        // the space comes back without a merge
        guard.decision = task -> false;
        engine.deleteAll();
        engine.refresh();
        engine.commit(() -> data("empty"));
        assertThat(engine.statistics().segments()).isZero();
        assertThat(engine.statistics().diskBytes()).isZero();
        assertThat(engine.statistics().heldDocuments()).isZero();
        assertThat(engine.statistics().tombstones()).isZero();
        assertThat(engine.statistics().removedDocuments()).isZero();
    }

    @Test
    public void testBufferIsBounded() throws Exception
    {
        maxBufferedBytes = 1 << 20;
        ShardEngine engine = create("shard");
        long largest = 0;
        for (long token = 0; token < 300; token++)
        {
            apply(engine, replace(token, FieldValue.ofBytes(VERSION, Bytes.wrap(new byte[10_000]))));
            long buffered = engine.statistics().bufferedBytes();
            assertThat(buffered).isLessThanOrEqualTo(maxBufferedBytes);
            largest = Math.max(largest, buffered);
        }
        assertThat(largest).isGreaterThan(maxBufferedBytes / 4);
        // what was written to segments is not visible, nor durable
        assertThat(tokens(engine)).isEmpty();
        assertThat(engine.statistics().heldDocuments()).isEqualTo(300);
        assertThat(engine.statistics().segments()).isPositive();
        assertThat(engine.statistics().diskBytes()).isGreaterThan(maxBufferedBytes);

        // the setting is read again
        maxBufferedBytes = 4 << 20;
        long mostBuffered = 0;
        for (long token = 300; token < 500; token++)
        {
            apply(engine, replace(token, FieldValue.ofBytes(VERSION, Bytes.wrap(new byte[10_000]))));
            mostBuffered = Math.max(mostBuffered, engine.statistics().bufferedBytes());
        }
        assertThat(mostBuffered).isGreaterThan(1 << 20);
        engine.refresh();
        assertThat(tokens(engine)).hasSize(500);
        engine.close();
        assertThat(committedTokens("shard")).isEmpty();
    }

    @Test(timeout = 60_000)
    public void testBufferIsBoundedWithSeveralThreads() throws Exception
    {
        maxBufferedBytes = 8 << 20;
        ShardEngine engine = create("shard");
        int threads = 4;
        int documents = 1000;
        // what each thread may be adding: a small document takes the first blocks of a new buffer
        long batchBytes = 100_000;
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        try
        {
            List<Future<Long>> results = new ArrayList<>();
            for (int thread = 0; thread < threads; thread++)
            {
                long first = (long) documents * thread;
                results.add(executor.submit(() -> {
                    long largest = 0;
                    for (long token = first; token < first + documents; token++)
                    {
                        apply(engine, replace(token, FieldValue.ofBytes(VERSION, Bytes.wrap(new byte[10_000]))));
                        largest = Math.max(largest, engine.statistics().bufferedBytes());
                    }
                    return largest;
                }));
            }
            for (Future<Long> result : results)
                assertThat(result.get()).isLessThanOrEqualTo(maxBufferedBytes + threads * batchBytes);
        }
        finally
        {
            executor.shutdown();
        }
        engine.refresh();
        assertThat(tokens(engine)).hasSize(threads * documents);
    }

    @Test
    public void testRemovedTombstonesAreReclaimed() throws Exception
    {
        ShardEngine engine = create("shard");
        List<DocumentUpdate> updates = new ArrayList<>();
        for (long token = 0; token < 30; token++)
            updates.add(token < 4 ? tombstone(token, purgeable(token, 0, 0)) : replace(token));
        assertThat(engine.apply(updates).rejections()).isEmpty();
        engine.refresh();

        // nothing but tombstones is removed from the segment
        engine.deleteMatching(longRange(EXPIRATION, 0, 1));
        assertReclaimed(engine, 28);
        engine.deleteTokens(TokenIntervals.of(2, 2));
        assertReclaimed(engine, 27);
        try (ShardReader reader = engine.acquireReader())
        {
            assertThat(tokensWithTombstones(reader)).hasSize(27).startsWith(3L, 4L);
        }
    }

    private static final String REMOVED_DOCUMENTS = "removed documents";

    private static void assertReclaimed(ShardEngine engine, long held) throws IOException
    {
        engine.expungeDeletes(() -> false);
        engine.refresh();
        assertThat(engine.statistics().removedDocuments()).as(REMOVED_DOCUMENTS).isZero();
        assertThat(engine.statistics().heldDocuments()).isEqualTo(held);
    }

    /** Writes segments, half of which is replaced by the next one, until a merge has been asked for. */
    private void writeUntilAMergeIsAsked(ShardEngine engine) throws IOException
    {
        int asked = guard.asked.size();
        for (int round = 0; guard.asked.size() == asked; round++)
        {
            assertThat(round).isLessThan(1000);
            for (long token = 0; token < 20; token++)
                apply(engine, replace(token % 2 == 0 ? token : 20 * round + token, version("v" + round)));
            engine.refresh();
            awaitMerges(engine);
        }
    }

    protected static void awaitMerges(ShardEngine engine)
    {
        await(() -> !engine.hasPendingMerges(), "the merges of the shard");
    }

    /** A merge is stopped or ended for its engine before the executor and the guard are done with it. */
    private void awaitExecutor()
    {
        await(() -> merges.merges().isEmpty(), "the merges of the executor");
    }

    /**
     * Polls the condition every 10 ms, and fails after a minute.
     */
    protected static void await(BooleanSupplier condition, String what)
    {
        long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(1);
        while (!condition.getAsBoolean())
        {
            assertThat(System.nanoTime() - deadline).as("waiting for " + what).isNegative();
            Uninterruptibles.sleepUninterruptibly(10, TimeUnit.MILLISECONDS);
        }
    }

    /**
     * A merge that ends after a refresh is told until the next one, also when no document changes in between.
     */
    @Test(timeout = 60_000)
    public void testMergedSinceRefresh() throws Exception
    {
        ShardEngine engine = create("shard");
        assertThat(engine.mergedSinceRefresh()).isFalse();
        guard.decision = task -> false;
        writeUntilAMergeIsAsked(engine);
        assertThat(engine.mergedSinceRefresh()).as("no merge ran").isFalse();
        guard.decision = task -> true;
        writeUntilAMergeIsAsked(engine);
        assertThat(engine.mergedSinceRefresh()).isTrue();
        // a refresh may find other merges
        for (int round = 0; engine.mergedSinceRefresh(); round++)
        {
            assertThat(round).isLessThan(100);
            engine.refresh();
            awaitMerges(engine);
        }
        writeUntilAMergeIsAsked(engine);
        assertThat(engine.mergedSinceRefresh()).isTrue();
        engine.close();
        assertThat(engine.mergedSinceRefresh()).isFalse();
    }

    @Test(timeout = 60_000)
    public void testMergesAreGivenToTheExecutor() throws Exception
    {
        ShardEngine engine = create("shard");
        List<Boolean> listed = new CopyOnWriteArrayList<>();
        guard.decision = task -> listed.add(merges.merges().contains(task) && engine.hasPendingMerges());
        writeUntilAMergeIsAsked(engine);
        assertThat(listed).isNotEmpty().containsOnly(true);
        assertThat(guard.asked).allSatisfy(task -> {
            assertThat(task.shardDirectory()).isEqualTo(directory("shard"));
            assertThat(task.tableName()).isEqualTo("keyspace.table");
            assertThat(task.kind()).isEqualTo(MergeTask.Kind.LIVE);
            assertThat(task.estimatedBytes()).isPositive();
            assertThat(task.isStopped()).isFalse();
        });
        MergeTask task = guard.asked.get(0);
        awaitExecutor();
        assertThat(task.writtenBytes()).isPositive();
        assertThat(task.backlogSegments()).isEqualTo(engine.statistics().backlogSegments());
        // too late
        task.stop();
        assertThat(task.isStopped()).isFalse();
        assertThat(engine.failure()).isNull();

        engine.setRole(ShardRole.BUILDING);
        int asked = guard.asked.size();
        writeUntilAMergeIsAsked(engine);
        assertThat(guard.asked.get(asked).kind()).isEqualTo(MergeTask.Kind.BACKGROUND);
    }

    @Test(timeout = 60_000)
    public void testMergeThatIsRefusedDoesNotStart() throws Exception
    {
        guard.decision = task -> false;
        ShardEngine engine = create("shard");
        writeUntilAMergeIsAsked(engine);
        assertThat(guard.asked).allSatisfy(task -> {
            assertThat(task.isStopped()).isTrue();
            assertThat(task.writtenBytes()).isZero();
        });
        assertThat(guard.started).isEmpty();
        long removed = engine.statistics().removedDocuments();
        assertThat(removed).isPositive();
        assertThatThrownBy(() -> engine.expungeDeletes(() -> false)).isInstanceOf(OperationStoppedException.class);
        assertThat(engine.statistics().removedDocuments()).isEqualTo(removed);
        assertThat(engine.failure()).isNull();

        // the segments are free to be merged when there is space
        guard.decision = task -> true;
        long live = engine.statistics().liveDocuments();
        assertReclaimed(engine, live);
    }

    @Test(timeout = 60_000)
    public void testStoppedMerge() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1), replace(2), replace(3), replace(4), replace(5), replace(6));
        engine.refresh();
        apply(engine, DocumentUpdate.remove(key(1)));
        // it has started when it is told to stop
        guard.decision = task -> {
            task.stop();
            return true;
        };
        assertThatThrownBy(() -> engine.expungeDeletes(() -> false)).isInstanceOf(OperationStoppedException.class);
        awaitExecutor();
        assertThat(guard.started).hasSize(1).allMatch(MergeTask::isStopped);
        assertThat(guard.started.get(0).kind()).isEqualTo(MergeTask.Kind.BACKGROUND);
        assertThat(engine.hasPendingMerges()).isFalse();
        assertThat(engine.failure()).isNull();
        engine.refresh();
        assertThat(engine.statistics().heldDocuments()).isEqualTo(6);
        assertThat(tokens(engine)).containsExactly(2L, 3L, 4L, 5L, 6L);

        guard.decision = task -> true;
        assertReclaimed(engine, 5);
    }

    @Test(timeout = 60_000)
    public void testShardsStayOpenWhenTheMergesAreShutDown() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1), replace(2));
        engine.refresh();
        merges.setEffectiveBacklogLimit(22);
        assertThat(merges.shutdown(1, TimeUnit.MINUTES)).isTrue();
        assertThat(merges.merges()).isEmpty();

        for (int round = 0; round < 30; round++)
        {
            apply(engine, replace(1, version("v" + round)));
            engine.refresh();
        }
        engine.maybeMerge();
        assertThat(engine.hasPendingMerges()).isFalse();
        assertThatThrownBy(() -> engine.expungeDeletes(() -> false)).isInstanceOf(OperationStoppedException.class);
        assertThat(guard.asked).isEmpty();
        assertThat(engine.failure()).isNull();
        engine.commit(() -> data("last"));
        engine.close();
        assertThat(committedTokens("shard")).containsExactly(1L, 2L);
    }

    @Test(timeout = 60_000)
    public void testMergesAfterASplitAreNotLive() throws Exception
    {
        ShardEngine engine = create("shard");
        List<DocumentUpdate> updates = new ArrayList<>();
        for (long token = 0; token < 100; token++)
            updates.add(replace(token));
        assertThat(engine.apply(updates).rejections()).isEmpty();
        engine.commit(() -> data("first"));
        ShardEngine part = closeAtEnd(engine.split(List.of(part("part", 0, 49))).get(0));
        assertThat(guard.asked).isEmpty();
        assertThat(part.statistics().heldDocuments()).isEqualTo(100);

        // a small new segment does not make the merge a live one
        apply(part, replace(20, version("new")));
        part.refresh();
        part.maybeMerge();
        awaitMerges(part);
        assertThat(guard.asked).isNotEmpty();
        assertThat(guard.asked.get(0).shardDirectory()).isEqualTo(directory("part"));
        assertThat(guard.asked.get(0).kind()).isEqualTo(MergeTask.Kind.BACKGROUND);
        part.refresh();
        assertThat(part.statistics().heldDocuments()).isBetween(50L, 51L);
        assertThat(tokens(part)).hasSize(50);

        // what the split gave has been merged
        int asked = guard.asked.size();
        writeUntilAMergeIsAsked(part);
        assertThat(guard.asked.get(asked).kind()).isEqualTo(MergeTask.Kind.LIVE);
    }

    @Test
    public void testRole() throws Exception
    {
        ShardEngine engine = closeAtEnd(factory.create(directory("shard"), data("created"), ShardRole.BUILDING));
        assertThat(engine.role()).isEqualTo(ShardRole.BUILDING);
        List<ShardEngine> parts = engine.split(List.of(part("low", 0, 1)));
        parts.forEach(this::closeAtEnd);
        assertThat(parts.get(0).role()).isEqualTo(ShardRole.BUILDING);
        engine.setRole(ShardRole.SERVING);
        assertThat(engine.role()).isEqualTo(ShardRole.SERVING);
        assertThat(parts.get(0).role()).isEqualTo(ShardRole.BUILDING);
        engine.close();
        ShardEngine reopened = closeAtEnd(factory.open(directory("shard"), ShardRole.BUILDING));
        assertThat(reopened.role()).isEqualTo(ShardRole.BUILDING);
    }

    @Test
    public void testCompletedIoIsReported() throws Exception
    {
        ShardEngine engine = create("shard");
        long created = completedIo("shard");
        assertThat(created).isPositive();
        create("other");
        assertThat(completedIo("shard")).isEqualTo(created);

        apply(engine, replace(1));
        engine.commit(() -> data("first"));
        assertThat(completedIo("shard")).isGreaterThan(created);

        assertThat(completedIo("low")).isZero();
        engine.split(List.of(part("low", 0, 1))).forEach(this::closeAtEnd);
        assertThat(completedIo("low")).isPositive();
    }

    @Test
    public void testVerify() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1));
        engine.commit(() -> data("first"));
        PinnedCommit commit = closeAtEnd(engine.pinLastCommit());
        commit.verify(() -> false);
        assertThatThrownBy(() -> commit.verify(() -> true)).isInstanceOf(OperationStoppedException.class);
        assertThat(engine.failure()).isNull();

        for (Path file : commit.files())
            Files.write(file, new byte[(int) Files.size(file)]);
        assertThatThrownBy(() -> commit.verify(() -> false))
        .isInstanceOfSatisfying(EngineFailedException.class,
                                failure -> assertThat(failure.reason()).isEqualTo(CORRUPT));
        assertThat(engine.failure().reason()).isEqualTo(CORRUPT);
        assertThatThrownBy(() -> engine.apply(List.of(replace(2)))).isInstanceOf(EngineFailedException.class);
    }

    @Test
    public void testVerifyOfAnOldPin() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1));
        engine.commit(() -> data("first"));
        PinnedCommit old = closeAtEnd(engine.pinLastCommit());
        engine.deleteAll();
        apply(engine, replace(2));
        engine.commit(() -> data("second"));
        PinnedCommit last = closeAtEnd(engine.pinLastCommit());
        List<Path> files = new ArrayList<>(old.files());
        files.removeAll(last.files());
        assertThat(files).isNotEmpty();
        for (Path file : files)
            Files.write(file, new byte[(int) Files.size(file)]);

        assertThatThrownBy(() -> old.verify(() -> false))
        .isInstanceOf(IOException.class)
        .isNotInstanceOf(EngineFailedException.class)
        .satisfies(e -> assertThat(files).anyMatch(file -> e.getMessage().contains(file.toString())));
        assertThat(engine.failure()).isNull();
        last.verify(() -> false);
        apply(engine, replace(3));
        engine.refresh();
        assertThat(tokens(engine)).containsExactly(2L, 3L);
        engine.commit(() -> data("third"));
        engine.close();
        assertThat(committedTokens("shard")).containsExactly(2L, 3L);
    }

    @Test
    public void testStoppedExpunge() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1), replace(2));
        engine.refresh();
        apply(engine, DocumentUpdate.remove(key(1)));
        engine.refresh();
        assertThatThrownBy(() -> engine.expungeDeletes(() -> true)).isInstanceOf(OperationStoppedException.class);
        assertThat(engine.failure()).isNull();
        apply(engine, replace(3));
        engine.refresh();
        assertThat(tokens(engine)).containsExactly(2L, 3L);
    }

    @Test
    public void testDeleteAll() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1, FieldValue.ofLong(LONG, 1)), tombstone(2));
        engine.commit(() -> data("first"));
        engine.refresh();
        apply(engine, replace(3));
        engine.deleteAll();
        assertThat(tokens(engine)).containsExactly(1L);
        // the name of a field can have another type from here on
        FieldDescription otherType = FieldDescription.of(LONG.name(), FieldType.TERMS);
        apply(engine, replace(4, FieldValue.ofBytes(otherType, bytes("x"))));
        engine.refresh();
        try (ShardReader reader = engine.acquireReader())
        {
            assertThat(tokensWithTombstones(reader)).containsExactly(4L);
        }
        engine.close();
        assertThat(committedTokens("shard")).containsExactly(1L);
    }

    @Test
    public void testMergesChangeNoContent() throws Exception
    {
        ShardEngine engine = create("shard");
        for (int round = 0; round < 5; round++)
        {
            for (long token = 0; token < 10; token++)
                apply(engine, replace(token, version("round" + round)));
            engine.refresh();
        }
        engine.maybeMerge();
        engine.expungeDeletes(() -> false);
        engine.refresh();
        try (ShardReader reader = engine.acquireReader())
        {
            assertThat(tokens(reader)).containsExactly(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L);
            assertThat(storedVersion(reader, key(3))).isEqualTo(bytes("round4"));
        }
    }

    @Test
    public void testCommitDataIsThatOfTheWriter() throws Exception
    {
        CommitData withVectors = new CommitData(Map.of("shard", "1", "empty", ""), Set.of("1f", "2f"));
        CommitData withoutVectors = new CommitData(Map.of("other", "2"), Set.of());
        ShardEngine engine = closeAtEnd(factory.create(directory("shard"), withVectors, ShardRole.SERVING));
        assertThat(engine.openedCommit()).isEqualTo(withVectors);
        assertThat(factory.readLastCommit(directory("shard"))).isEqualTo(withVectors);
        engine.close();

        // no document changes, and nothing is taken over from the commit that was opened
        ShardEngine again = open("shard");
        assertThat(again.openedCommit()).isEqualTo(withVectors);
        again.commit(() -> withoutVectors);
        assertThat(again.openedCommit()).isEqualTo(withVectors);
        assertThat(factory.readLastCommit(directory("shard"))).isEqualTo(withoutVectors);
        try (PinnedCommit commit = again.pinLastCommit())
        {
            assertThat(commit.data()).isEqualTo(withoutVectors);
        }
        again.close();
        assertThat(open("shard").openedCommit()).isEqualTo(withoutVectors);
    }

    @Test
    public void testCommitDataThatFails() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1));
        IllegalArgumentException error = new IllegalArgumentException("data");
        assertThatThrownBy(() -> engine.commit(() -> { throw error; })).isSameAs(error);
        assertThat(engine.failure()).isNull();
        assertThat(factory.readLastCommit(directory("shard"))).isEqualTo(data("created"));

        AtomicLong calls = new AtomicLong();
        engine.commit(() -> {
            calls.incrementAndGet();
            return data("first");
        });
        assertThat(calls).hasValue(1);
        engine.close();
        assertThat(committedTokens("shard")).containsExactly(1L);
    }

    @Test
    public void testStepBeforeACommitIsDurable() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1));
        List<String> calls = new ArrayList<>();
        engine.commit(() -> {
            calls.add("data");
            return data("first");
        }, () -> {
            calls.add("step");
            assertThat(factory.readLastCommit(directory("shard"))).isEqualTo(data("created"));
        });
        assertThat(calls).containsExactly("data", "step");
        assertThat(factory.readLastCommit(directory("shard"))).isEqualTo(data("first"));
    }

    @Test
    public void testStepBeforeACommitIsDurableThatFails() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1));
        engine.commit(() -> data("first"));
        apply(engine, replace(2));
        IOException error = new IOException("step");
        assertThatThrownBy(() -> engine.commit(() -> data("second"), () -> { throw error; }))
            .isInstanceOf(EngineFailedException.class).hasRootCause(error);
        assertThat(engine.failure()).isNotNull();
        engine.close();
        assertThat(factory.readLastCommit(directory("shard"))).isEqualTo(data("first"));
        assertThat(committedTokens("shard")).containsExactly(1L);
    }

    /**
     * What the supplier reads has a lock of its own, which no thread holds while it calls the engine.
     */
    @Test(timeout = 60_000)
    public void testCommitDataDescribesTheDocumentsOfTheCommit() throws Exception
    {
        ShardEngine engine = create("shard");
        ReentrantLock lock = new ReentrantLock();
        List<Long> announced = new ArrayList<>();
        CountDownLatch started = new CountDownLatch(1);
        AtomicBoolean done = new AtomicBoolean();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try
        {
            Future<?> writer = executor.submit(() -> {
                for (long token = 0; token < 100_000 && !done.get(); token++)
                {
                    // announced before the document is applied, and the lock is free again by then
                    lock.lock();
                    try
                    {
                        announced.add(token);
                    }
                    finally
                    {
                        lock.unlock();
                    }
                    apply(engine, replace(token));
                    started.countDown();
                }
                return null;
            });
            started.await();
            for (int i = 0; i < 20; i++)
            {
                engine.commit(() -> {
                    lock.lock();
                    try
                    {
                        return data(Long.toString(announced.get(announced.size() - 1)));
                    }
                    finally
                    {
                        lock.unlock();
                    }
                });
                try (PinnedCommit commit = engine.pinLastCommit(); ShardReader reader = commit.openReader())
                {
                    long described = Long.parseLong(commit.data().userData().get("name"));
                    List<Long> committed = tokens(reader);
                    assertThat(committed).isNotEmpty();
                    assertThat(committed.get(committed.size() - 1)).isLessThanOrEqualTo(described);
                }
            }
            done.set(true);
            writer.get();
        }
        finally
        {
            done.set(true);
            executor.shutdown();
        }
    }

    /**
     * A document added for a key that has none is found and replaced as any other, also in the same batch.
     */
    @Test
    public void testAddedDocumentIsReplacedLikeAnother() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, add(1), add(2), replace(2));
        apply(engine, replace(1), add(3));
        engine.refresh();
        try (ShardReader reader = engine.acquireReader())
        {
            assertThat(tokensWithTombstones(reader)).containsExactly(1L, 2L, 3L);
            assertThat(reader.lookup(key(1))).isNotNull();
        }
        assertThat(engine.statistics().liveDocuments()).isEqualTo(3);
    }

    @Test(timeout = 60_000)
    public void testReplacedKeyIsAlwaysThereOnce() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1));
        engine.refresh();
        CountDownLatch started = new CountDownLatch(1);
        AtomicBoolean done = new AtomicBoolean();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try
        {
            Future<?> writer = executor.submit(() -> {
                while (!done.get())
                {
                    apply(engine, replace(1), tombstone(1), replace(1));
                    started.countDown();
                }
                return null;
            });
            started.await();
            int changed = 0;
            while (changed < 100)
            {
                if (writer.isDone())
                    writer.get();
                if (engine.refresh())
                    changed++;
                try (ShardReader reader = engine.acquireReader())
                {
                    assertThat(tokensWithTombstones(reader)).containsExactly(1L);
                }
            }
            done.set(true);
            writer.get();
        }
        finally
        {
            done.set(true);
            executor.shutdown();
        }
    }

    @Test
    public void testPinnedCommitKeepsItsFiles() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1));
        engine.commit(() -> data("first"));
        PinnedCommit pinned = engine.pinLastCommit();
        PinnedCommit pinnedAgain = engine.pinLastCommit();
        pinnedAgain.close();
        pinnedAgain.close();

        apply(engine, replace(2), DocumentUpdate.remove(key(1)));
        engine.commit(() -> data("second"));
        engine.expungeDeletes(() -> false);
        engine.commit(() -> data("third"));
        engine.close();

        assertThat(pinned.data()).isEqualTo(data("first"));
        Path linked = Files.createDirectory(directory("linked"));
        for (Path file : pinned.files())
            Files.createLink(linked.resolve(file.getFileName()), file);
        try (ShardReader reader = pinned.openReader())
        {
            pinned.close();
            assertThat(tokens(reader)).containsExactly(1L);
        }
        assertThatThrownBy(pinned::files).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(pinned::openReader).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> pinned.verify(() -> false)).isInstanceOf(IllegalStateException.class);

        assertThat(factory.readLastCommit(linked)).isEqualTo(data("first"));
        ShardEngine copy = open("linked");
        assertThat(tokens(copy)).containsExactly(1L);
        apply(copy, replace(5));
        copy.commit(() -> data("copy"));
        assertThat(committedTokens("shard")).containsExactly(2L);
    }

    @Test
    public void testOpeningEndsThePinsOfThePreviousEngine() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1));
        engine.commit(() -> data("first"));
        PinnedCommit pinned = engine.pinLastCommit();
        List<Path> files = new ArrayList<>(pinned.files());
        engine.deleteAll();
        engine.commit(() -> data("second"));
        engine.close();
        assertThat(files).allSatisfy(file -> assertThat(file).exists());

        open("shard");
        assertThat(files).anySatisfy(file -> assertThat(file).doesNotExist());
        pinned.close();
        assertThat(factory.readLastCommit(directory("shard"))).isEqualTo(data("second"));
    }

    @Test
    public void testSplit() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1, version("a")), tombstone(2), replace(3), tombstone(4), replace(99));
        List<ShardEngine.Part> parts = List.of(part("low", Long.MIN_VALUE, 2), part("high", 3, 50));
        assertThatThrownBy(() -> engine.split(parts)).isInstanceOf(IllegalStateException.class);
        assertThat(directory("low")).doesNotExist();

        engine.commit(() -> data("first"));
        List<ShardEngine> engines = engine.split(parts);
        engines.forEach(this::closeAtEnd);
        assertThat(engines).hasSize(2);
        assertThat(engines.get(0).openedCommit()).isEqualTo(data("low"));
        try (ShardReader reader = engines.get(0).acquireReader())
        {
            assertThat(tokensWithTombstones(reader)).containsExactly(1L, 2L);
            assertThat(storedVersion(reader, key(1))).isEqualTo(bytes("a"));
        }
        try (ShardReader reader = engines.get(1).acquireReader())
        {
            assertThat(tokensWithTombstones(reader)).containsExactly(3L, 4L);
        }

        // the shards are independent, and the parts are durable as they were returned
        apply(engines.get(0), replace(0));
        engines.get(0).close();
        assertThat(committedTokens("low")).containsExactly(1L);
        apply(engine, replace(5));
        engine.refresh();
        assertThat(tokens(engine)).containsExactly(1L, 3L, 5L, 99L);
    }

    private ShardEngine.Part part(String name, long first, long last)
    {
        return new ShardEngine.Part(directory(name), TokenIntervals.of(first, last), data(name));
    }

    @Test
    public void testSplitThatFails() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1));
        engine.commit(() -> data("first"));
        Files.createDirectory(directory("high"));
        Files.createFile(directory("high").resolve("file"));

        assertThatThrownBy(() -> engine.split(List.of(part("low", 0, 1), part("high", 2, 3))))
        .isInstanceOf(IOException.class);
        assertThat(engine.failure()).isNull();
        apply(engine, replace(2));
        engine.refresh();
        assertThat(tokens(engine)).containsExactly(1L, 2L);
    }

    @Test
    public void testAddShards() throws Exception
    {
        ShardEngine low = create("low");
        apply(low, replace(1, version("a")), tombstone(2), replace(3));
        low.commit(() -> data("low"));
        apply(low, DocumentUpdate.remove(key(1)));
        low.commit(() -> data("low"));
        apply(low, replace(4));
        ShardEngine high = create("high");
        apply(high, replace(11, version("b")));
        high.commit(() -> data("high"));
        high.close();

        ShardEngine merged = create("merged");
        List<Path> sources = List.of(directory("low"), directory("high"));
        assertThatThrownBy(() -> merged.addShards(sources)).isInstanceOf(IOException.class);
        assertThat(merged.failure()).isNull();
        merged.refresh();
        assertThat(tokens(merged)).isEmpty();

        low.close();
        long sequence = merged.addShards(sources);
        assertThat(tokens(merged)).isEmpty();
        merged.refresh();
        assertThat(merged.commit(() -> data("merged"))).isGreaterThanOrEqualTo(sequence);
        try (ShardReader reader = merged.acquireReader())
        {
            assertThat(tokensWithTombstones(reader)).containsExactly(2L, 3L, 11L);
            assertThat(storedVersion(reader, key(11))).isEqualTo(bytes("b"));
        }
        merged.close();

        assertThat(factory.readLastCommit(directory("merged"))).isEqualTo(data("merged"));
        assertThat(committedTokens("low")).containsExactly(3L);
        assertThat(committedTokens("high")).containsExactly(11L);

        // the sources are not needed after the commit
        FileUtils.deleteDirectory(directory("low").toFile());
        FileUtils.deleteDirectory(directory("high").toFile());
        assertThat(committedTokens("merged")).containsExactly(3L, 11L);
    }

    @Test
    public void testDirectoriesThatCannotBeUsed() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1));
        engine.commit(() -> data("first"));
        assertThatThrownBy(() -> factory.open(directory("shard"), ShardRole.SERVING)).isInstanceOf(IOException.class)
                                                                  .isNotInstanceOf(EngineFailedException.class);
        assertThatThrownBy(() -> factory.create(directory("shard"), data("again"), ShardRole.SERVING))
        .isInstanceOf(IOException.class);
        assertCorrupt("missing");
        Files.createDirectory(directory("empty"));
        assertCorrupt("empty");

        List<Path> files;
        try (PinnedCommit commit = engine.pinLastCommit())
        {
            files = new ArrayList<>(commit.files());
        }
        engine.close();
        for (Path file : files)
            Files.write(file, new byte[(int) Files.size(file)]);
        assertCorrupt("shard");
    }

    private void assertCorrupt(String name)
    {
        assertThatThrownBy(() -> factory.open(directory(name), ShardRole.SERVING))
        .isInstanceOfSatisfying(EngineFailedException.class,
                                failure -> assertThat(failure.reason()).isEqualTo(CORRUPT));
        assertThatThrownBy(() -> factory.readLastCommit(directory(name)))
        .isInstanceOfSatisfying(EngineFailedException.class,
                                failure -> assertThat(failure.reason()).isEqualTo(CORRUPT));
    }

    @Test
    public void testClosedEngine() throws Exception
    {
        ShardEngine engine = create("shard");
        engine.close();
        engine.close();
        assertThatThrownBy(() -> engine.apply(List.of(replace(1)))).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(engine::refresh).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(engine::acquireReader).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> engine.commit(() -> data("first"))).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(engine::maybeMerge).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> engine.deleteTokens(TokenIntervals.ALL)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> engine.deleteMatching(everyDocument())).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(engine::deleteAll).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> engine.addShards(List.of())).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> engine.split(List.of())).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(engine::pinLastCommit).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> engine.expungeDeletes(() -> false)).isInstanceOf(IllegalStateException.class);
        assertThat(engine.hasPendingMerges()).isFalse();
        assertThat(engine.failure()).isNull();
        assertThat(engine.openedCommit()).isEqualTo(data("created"));
        assertThat(open("shard").openedCommit()).isEqualTo(data("created"));
    }
}
