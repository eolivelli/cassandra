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

package org.apache.cassandra.index.json.read;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import javax.annotation.Nullable;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.awaitility.Awaitility;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DurationSpec;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.exceptions.IncompatibleSchemaException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.builds.UnbuiltRanges;
import org.apache.cassandra.index.json.document.DocumentBuilder;
import org.apache.cassandra.index.json.document.DocumentSort;
import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.DocumentKey;
import org.apache.cassandra.index.json.engine.DocumentUpdate;
import org.apache.cassandra.index.json.engine.SortOrder;
import org.apache.cassandra.index.json.engine.SortPosition;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.query.QuerySort;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.index.json.space.SearchSpace;
import org.apache.cassandra.index.json.write.RefreshScheduler;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.index.json.read.SortAnswer.Note.ESTIMATED_MATCHES;
import static org.apache.cassandra.index.json.read.SortAnswer.Note.UNDECIDED_DOCUMENTS;
import static org.apache.cassandra.index.json.read.SortAnswer.Note.UNSORTED_DOCUMENTS_LEFT_OUT;
import static org.apache.cassandra.index.json.read.SortAnswer.Reason.AWAITS_HINTS;
import static org.apache.cassandra.index.json.read.SortAnswer.Reason.INCOMPLETE;
import static org.apache.cassandra.index.json.read.SortAnswer.Reason.NOT_INDEXED;
import static org.apache.cassandra.index.json.read.SortAnswer.Reason.NOT_OWNED;
import static org.apache.cassandra.index.json.read.SortAnswer.Scope.ALL_QUERIES;
import static org.apache.cassandra.index.json.read.SortAnswer.Scope.SORTS_BY_PATH;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The replica side of sorted queries, on the shards of a real index.
 */
@RunWith(BMUnitRunner.class)
public class SortSearchTest extends CQLTester
{
    private static volatile boolean failsToSort;
    /** Set for the threads that read a row to wait, once there is one. */
    @Nullable
    private static volatile CountDownLatch rowsWait;
    private static final Semaphore rowsRead = new Semaphore(0);
    /** What a search looks at after the tokens of the node, null when it is not observed. */
    @Nullable
    private static volatile List<String> looks;
    /** The one of them during which the node gets the tokens of another one. */
    private static volatile String lookThatGetsTokens;

    private static final int ROWS = 200;
    private static final long MIB = 1 << 20;
    private static final long INTERVAL_MS = TimeUnit.HOURS.toMillis(1);
    private static final String BY_AGE = "{\"sort\": {\"age\": 1}}";
    /** The time of the last tick that the test made. */
    private static long lastTick;

    private StorageCompatibilityMode mode;
    private boolean allowCreate;
    private boolean skipValidation;
    private int maxRecheckRows;
    private DataStorageSpec.LongBytesBound maxRecheckBytes;
    private DurationSpec.LongMillisecondsBound queueTimeout;

    private JsonIndex index;
    /** What the threads of {@link #searches} would run; the tests run it. */
    private final Deque<Runnable> started = new ConcurrentLinkedDeque<>();
    private NodeSearches searches;
    /** Whether the node waits for hints. */
    private boolean awaitsHints;

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization(() -> {
            Config config = DatabaseDescriptor.loadConfig();
            config.json_index.refresh_interval_ms = (int) INTERVAL_MS;
            config.json_index.refresh_max_interval_ms = (int) INTERVAL_MS;
            config.json_index.refresh_wait_delay_ms = (int) INTERVAL_MS;
            return config;
        });
        CQLTester.setUpClass();
        ring().updateNormalTokens(List.of(new LongToken(0)), FBUtilities.getBroadcastAddressAndPort());
    }

    private static TokenMetadata ring()
    {
        return StorageService.instance.getTokenMetadata();
    }

    @Before
    public void createTableAndIndex() throws Exception
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        allowCreate = settings().allow_create;
        skipValidation = settings().skip_validation;
        maxRecheckRows = settings().max_recheck_rows;
        maxRecheckBytes = settings().max_recheck_bytes;
        queueTimeout = settings().search_queue_timeout;
        settings().allow_create = true;

        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        String name = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING 'JsonIndex' " +
                                  "WITH OPTIONS = {'sort_paths': 'age, name', 'max_document_bytes': '1000', " +
                                  "'max_exact_bytes': '100'}");
        index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(name);
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        searches = searches(4, 8);
    }

    @After
    public void restore()
    {
        settings().allow_create = allowCreate;
        settings().skip_validation = skipValidation;
        settings().max_recheck_rows = maxRecheckRows;
        settings().max_recheck_bytes = maxRecheckBytes;
        settings().search_queue_timeout = queueTimeout;
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        assertThat(searches.size()).isZero();
        assertThat(RunningQueries.node().running()).isEmpty();
        assertThat(SearchSpace.node().reserved()).isZero();
    }

    private static JsonIndexOptions settings()
    {
        return DatabaseDescriptor.getRawConfig().json_index;
    }

    private NodeSearches searches(int threads, int slots)
    {
        return new NodeSearches(new SearchExecutor(started::add, threads, slots),
                                table -> table == getCurrentColumnFamilyStore() ? index.reads() : null,
                                SearchSpace.node(), keyspace -> awaitsHints, approxTime::now);
    }

    /**
     * The coordinators may not know yet that the index is being built, as when this node takes the ranges of another
     * one: the rows are in the table and not in the index.
     */
    @Test
    public void testIndexNotBuilt() throws Throwable
    {
        writeRows();
        SecondaryIndexManager indexes = getCurrentColumnFamilyStore().indexManager;
        indexes.reportIndexBuilding(index);
        assertThat(failure(request(BY_AGE, null, null, 10, MIB)))
            .isEqualTo(RequestFailureReason.INDEX_BUILD_IN_PROGRESS);
        Outcome waiting = start(waitingRequest());
        runAll();
        assertThat(waiting.failure).isEqualTo(RequestFailureReason.INDEX_BUILD_IN_PROGRESS);
        indexes.reportIndexFailed(index);
        assertThat(failure(request(BY_AGE, null, null, 10, MIB))).isEqualTo(RequestFailureReason.INDEX_NOT_AVAILABLE);
        indexes.reportIndexBuilt(index);
        SortAnswer first = answer(request(BY_AGE, null, null, 10, MIB));
        assertThat(first.entries).hasSize(10);

        // the build starts after the request has come, after the first answer, or while the search waits for a refresh
        Outcome queued = start(request(BY_AGE, null, null, 10, MIB));
        indexes.reportIndexBuilding(index);
        runAll();
        assertThat(queued.failure).isEqualTo(RequestFailureReason.INDEX_BUILD_IN_PROGRESS);
        assertThat(failure(request(BY_AGE, null, first.bound, 10, MIB)))
            .isEqualTo(RequestFailureReason.INDEX_BUILD_IN_PROGRESS);
        indexes.reportIndexBuilt(index);
        write(ROWS, document(ROWS));
        Outcome parked = start(waitingRequest());
        runAll();
        assertThat(parked.calls).isZero();
        indexes.reportIndexBuilding(index);
        refresh();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> !started.isEmpty());
        runAll();
        assertThat(parked.failure).isEqualTo(RequestFailureReason.INDEX_BUILD_IN_PROGRESS);
    }

    /** Waits until the indexer threads have applied what the shards have queued, which no reader shows yet. */
    private void applyWrites() throws Exception
    {
        for (ShardQueue queue : index.lifecycle().shards().queues().queues())
            assertThat(queue.barrier().await(1, TimeUnit.MINUTES)).isTrue();
    }

    /** Then refreshes every shard. */
    private void refresh() throws Exception
    {
        applyWrites();
        lastTick = Math.max(nanoTime(), lastTick) + TimeUnit.MILLISECONDS.toNanos(INTERVAL_MS);
        RefreshScheduler.node().tick(lastTick).get(1, TimeUnit.MINUTES);
    }

    // rows

    @Nullable
    private static Integer age(int k)
    {
        return k % 7 == 0 ? null : k % 10;
    }

    private static String name(int k)
    {
        return "n" + k % 3;
    }

    private static String document(int k)
    {
        return "{\"name\": \"" + name(k) + '"' + (age(k) == null ? "" : ", \"age\": " + age(k)) + '}';
    }

    /** A document over max_document_bytes, whose values the index does not know. */
    private static String large(int k)
    {
        return document(k).replace("{", "{\"pad\": \"" + "x".repeat(1000) + "\", ");
    }

    private void write(int k, String document) throws Throwable
    {
        settings().skip_validation = true;
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", k, document);
        settings().skip_validation = skipValidation;
    }

    private void writeRows() throws Throwable
    {
        for (int k = 0; k < ROWS; k++)
            write(k, document(k));
        refresh();
    }

    private static long token(int k)
    {
        return DatabaseDescriptor.getPartitioner().getToken(Int32Type.instance.decompose(k)).getLongValue();
    }

    /** Missing first, then the numbers. */
    private static final Comparator<Integer> AGE =
        Comparator.comparing(SortSearchTest::age, Comparator.nullsFirst(Comparator.naturalOrder()));
    private static final Comparator<Integer> TOKEN = Comparator.comparing(SortSearchTest::token);

    private static List<Integer> allRows(Comparator<Integer> order)
    {
        List<Integer> rows = new ArrayList<>();
        for (int k = 0; k < ROWS; k++)
            rows.add(k);
        rows.sort(order);
        return rows;
    }

    // requests

    private static final class Outcome implements NodeSearches.Reply
    {
        private volatile SortAnswer answer;
        private volatile RequestFailureReason failure;
        private volatile int calls;

        @Override
        public void answer(SortAnswer answer)
        {
            this.answer = answer;
            calls++;
        }

        @Override
        public void failure(RequestFailureReason reason)
        {
            this.failure = reason;
            calls++;
        }
    }

    private SortRequest request(String expression, @Nullable SortPosition pageStart,
                                @Nullable SortPosition continueAfter, int maxEntries, long maxBytes)
    {
        ByteBuffer value = index.reads()
                                .customExpressionFor(currentTableMetadata(), ByteBufferUtil.bytes(expression))
                                .getValue();
        return new SortRequest(TimeUUID.Generator.nextTimeUUID(), currentTableMetadata().id, value, TokenIntervals.ALL,
                               pageStart, continueAfter, maxEntries, maxBytes, false, FBUtilities.nowInSeconds(), 0);
    }

    private SortRequest countRequest(String expression, TokenIntervals tokens, boolean acceptIncomplete, long nowInSec)
    {
        ByteBuffer value = index.reads()
                                .customExpressionFor(currentTableMetadata(), ByteBufferUtil.bytes(expression))
                                .getValue();
        return SortRequest.count(TimeUUID.Generator.nextTimeUUID(), currentTableMetadata().id, value, tokens,
                                 acceptIncomplete, nowInSec, 0, true);
    }

    private SortRequest copyOfCount()
    {
        SortRequest request = countRequest("{}");
        return SortRequest.count(request.id, request.table, request.expression, request.tokens, false,
                                 request.nowInSec, 0, false);
    }

    private SortRequest countRequest(String expression)
    {
        return countRequest(expression, TokenIntervals.ALL, false, FBUtilities.nowInSeconds());
    }

    private long count(String expression)
    {
        SortAnswer answer = answer(countRequest(expression));
        assertThat(answer.excluded).isEmpty();
        assertThat(answer.incomplete).isEmpty();
        assertThat(answer.notes).isEmpty();
        assertThat(answer.counters.rowsRead).isZero();
        return answer.count;
    }

    private void checkCount(String expression, long count, long rowsRead, long undecided)
    {
        checkCount(countRequest(expression), count, rowsRead, undecided);
    }

    private void checkCount(SortRequest request, long count, long rowsRead, long undecided)
    {
        SortAnswer answer = answer(request);
        assertThat(answer.excluded).isEmpty();
        assertThat(answer.count).isEqualTo(count);
        assertThat(answer.counters.rowsRead).isEqualTo(rowsRead);
        assertThat(answer.notes.getOrDefault(UNDECIDED_DOCUMENTS, 0L)).isEqualTo(undecided);
        if (undecided == 0)
            assertThat(answer.notes).isEmpty();
    }

    private long estimatedMatches(String expression)
    {
        return answer(countRequest(expression)).notes.getOrDefault(ESTIMATED_MATCHES, 0L);
    }

    private static SortRequest with(SortRequest request, TableId table, TokenIntervals tokens, long nowInSec)
    {
        return new SortRequest(request.id, table, request.expression, tokens, request.pageStart,
                               request.continueAfter, request.maxEntries, request.maxBytes, request.acceptIncomplete,
                               nowInSec, request.elapsedNanos);
    }

    private static SortRequest with(SortRequest request, long elapsedNanos)
    {
        return new SortRequest(request.id, request.table, request.expression, request.tokens, request.pageStart,
                               request.continueAfter, request.maxEntries, request.maxBytes, request.acceptIncomplete,
                               request.nowInSec, elapsedNanos);
    }

    private Outcome start(SortRequest request, long deadline)
    {
        Outcome outcome = new Outcome();
        searches.search(request, deadline, outcome);
        return outcome;
    }

    private Outcome start(SortRequest request)
    {
        return start(request, Long.MAX_VALUE);
    }

    private void runAll()
    {
        while (!started.isEmpty())
            started.poll().run();
    }

    private SortAnswer answer(SortRequest request)
    {
        Outcome outcome = start(request);
        runAll();
        assertThat(outcome.failure).isNull();
        assertThat(outcome.calls).isEqualTo(1);
        return outcome.answer;
    }

    private RequestFailureReason failure(SortRequest request)
    {
        Outcome outcome = start(request);
        runAll();
        assertThat(outcome.answer).isNull();
        assertThat(outcome.calls).isEqualTo(1);
        return outcome.failure;
    }

    private static List<Integer> keys(SortAnswer answer)
    {
        List<Integer> keys = new ArrayList<>();
        for (SortAnswer.Entry entry : answer.entries)
        {
            int key = Int32Type.instance.compose(ByteBuffer.wrap(entry.position.key().array()));
            assertThat(entry.position.token()).isEqualTo(token(key));
            keys.add(key);
        }
        return keys;
    }

    /** All the rows of a sort, in answers of at most this many entries and bytes. */
    private List<Integer> read(String expression, int maxEntries, long maxBytes)
    {
        List<Integer> keys = new ArrayList<>();
        SortPosition continueAfter = null;
        do
        {
            SortAnswer answer = answer(request(expression, null, continueAfter, maxEntries, maxBytes));
            assertThat(answer.entries.size()).isLessThanOrEqualTo(maxEntries);
            assertThat(answer.excluded).isEmpty();
            keys.addAll(keys(answer));
            continueAfter = answer.bound;
        }
        while (continueAfter != null);
        return keys;
    }

    @Test
    public void tokensWhoseRowsAreNotBuiltAreReported() throws Throwable
    {
        writeRows();
        flush();
        TokenIntervals unbuilt = TokenIntervals.of(List.of(new TokenIntervals.Interval(-(1L << 61), 0),
                                                           new TokenIntervals.Interval(1L << 62, Long.MAX_VALUE)));
        index.lifecycle().shards().reported().set(unbuilt, TokenIntervals.NONE);

        List<Integer> expected = allRows(AGE.thenComparing(TOKEN));
        expected.removeIf(k -> unbuilt.contains(token(k)));
        assertThat(expected).isNotEmpty().hasSizeLessThan(ROWS);
        SortRequest request = request(BY_AGE, null, null, 1000, MIB);
        SortAnswer answer = answer(request);
        assertThat(keys(answer)).isEqualTo(expected);
        assertThat(answer.excluded).hasSize(1);
        assertThat(answer.excluded.get(0).reason).isEqualTo(NOT_INDEXED);
        assertThat(answer.excluded.get(0).tokens).isEqualTo(unbuilt);
        // a continuation too, also when the sstable came after the first answer
        index.lifecycle().shards().reported().set(TokenIntervals.NONE, TokenIntervals.NONE);
        SortPosition bound = answer(request(BY_AGE, null, null, 50, MIB)).bound;
        index.lifecycle().shards().reported().set(unbuilt, TokenIntervals.NONE);
        SortAnswer next = answer(request(BY_AGE, null, bound, 1000, MIB));
        assertThat(keys(next)).isNotEmpty().allMatch(k -> !unbuilt.contains(token(k)));
        assertThat(next.excluded).hasSize(1);
        assertThat(next.excluded.get(0).tokens).isEqualTo(unbuilt);
        // only those that the request asks for
        TokenIntervals asked = TokenIntervals.of(-1, 1L << 61);
        answer = answer(with(request, request.table, asked, request.nowInSec));
        assertThat(answer.excluded).hasSize(1);
        assertThat(answer.excluded.get(0).tokens).isEqualTo(TokenIntervals.of(-1, 0));

        index.lifecycle().shards().reported().set(TokenIntervals.NONE, TokenIntervals.NONE);
        assertThat(read(BY_AGE, 1000, MIB)).isEqualTo(allRows(AGE.thenComparing(TOKEN)));

        // those that lack a few rows are searched when the request accepts it
        index.lifecycle().shards().reported().set(TokenIntervals.NONE, unbuilt);
        answer = answer(request);
        assertThat(keys(answer)).isEqualTo(expected);
        checkReport(answer.excluded, unbuilt, INCOMPLETE, ALL_QUERIES);
        assertThat(answer.incomplete).isEmpty();
        answer = answer(accepting(request));
        assertThat(keys(answer)).isEqualTo(allRows(AGE.thenComparing(TOKEN)));
        assertThat(answer.excluded).isEmpty();
        checkReport(answer.incomplete, unbuilt, INCOMPLETE, ALL_QUERIES);
        // a token that is not indexed either is reported once
        index.lifecycle().shards().reported().set(unbuilt, unbuilt);
        answer = answer(accepting(request));
        checkReport(answer.excluded, unbuilt, NOT_INDEXED, ALL_QUERIES);
        assertThat(answer.incomplete).isEmpty();
        index.lifecycle().shards().reported().set(TokenIntervals.NONE, TokenIntervals.NONE);
    }

    /** It leaves the tokens to others, without a wait and without a place among the counts, unless none is left. */
    @Test
    public void nodeThatAwaitsHints() throws Throwable
    {
        writeRows();
        flush();
        awaitsHints = true;
        SortRequest sort = request(BY_AGE, null, null, 1000, MIB);
        SortAnswer answer = answer(sort);
        assertThat(answer.entries).isEmpty();
        checkReport(answer.excluded, TokenIntervals.ALL, AWAITS_HINTS, ALL_QUERIES);
        answer = answer(accepting(sort));
        assertThat(keys(answer)).isEqualTo(allRows(AGE.thenComparing(TOKEN)));
        assertThat(answer.excluded).isEmpty();
        checkReport(answer.incomplete, TokenIntervals.ALL, AWAITS_HINTS, ALL_QUERIES);

        answer = answer(countRequest("{}"));
        assertThat(answer.count).isZero();
        checkReport(answer.excluded, TokenIntervals.ALL, AWAITS_HINTS, ALL_QUERIES);
        answer = answer(countRequest("{}", TokenIntervals.ALL, true, FBUtilities.nowInSeconds()));
        assertThat(answer.count).isEqualTo(ROWS);
        checkReport(answer.incomplete, TokenIntervals.ALL, AWAITS_HINTS, ALL_QUERIES);

        // what the index lacks keeps its own reason
        TokenIntervals unbuilt = TokenIntervals.of(0, 1L << 62);
        TokenIntervals others = TokenIntervals.difference(TokenIntervals.ALL, unbuilt);
        UnbuiltRanges reported = index.lifecycle().shards().reported();
        reported.set(unbuilt, TokenIntervals.NONE);
        checkTwoReports(answer(sort).excluded, others, AWAITS_HINTS, unbuilt, NOT_INDEXED);
        answer = answer(accepting(sort));
        checkReport(answer.excluded, unbuilt, NOT_INDEXED, ALL_QUERIES);
        checkReport(answer.incomplete, others, AWAITS_HINTS, ALL_QUERIES);
        reported.set(TokenIntervals.NONE, unbuilt);
        // the rows of the hints are missing there too
        checkReport(answer(sort).excluded, TokenIntervals.ALL, AWAITS_HINTS, ALL_QUERIES);
        checkTwoReports(answer(accepting(sort)).incomplete, TokenIntervals.ALL, AWAITS_HINTS, unbuilt, INCOMPLETE);
        reported.set(TokenIntervals.NONE, TokenIntervals.NONE);

        // a row that no shard shows yet
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", ROWS, "{}");
        String fresh = "{\"refresh\": \"wait_for\"}";
        checkReport(answer(countRequest(fresh)).excluded, TokenIntervals.ALL, AWAITS_HINTS, ALL_QUERIES);
        awaitsHints = false;
        assertThat(count("{}")).isEqualTo(ROWS);
    }

    private static void checkTwoReports(List<SortAnswer.Report> reports, TokenIntervals tokens,
                                        SortAnswer.Reason reason, TokenIntervals otherTokens,
                                        SortAnswer.Reason otherReason)
    {
        assertThat(reports).extracting(report -> report.reason).containsExactlyInAnyOrder(reason, otherReason);
        for (SortAnswer.Report report : reports)
            assertThat(report.tokens).isEqualTo(report.reason == reason ? tokens : otherTokens);
    }

    @Test
    public void rowsAreGivenInTheOrderOfTheSort() throws Throwable
    {
        writeRows();
        Comparator<Integer> name = Comparator.comparing(SortSearchTest::name);
        for (int maxEntries : new int[]{ 1000, 7, 1 })
        {
            assertThat(read(BY_AGE, maxEntries, MIB)).isEqualTo(allRows(AGE.thenComparing(TOKEN)));
            // the ties are ascending in both directions
            assertThat(read("{\"sort\": {\"age\": -1}}", maxEntries, MIB))
            .isEqualTo(allRows(AGE.reversed().thenComparing(TOKEN)));
        }
        assertThat(read("{\"sort\": [{\"name\": -1}, {\"age\": 1}]}", 30, MIB))
        .isEqualTo(allRows(name.reversed().thenComparing(AGE).thenComparing(TOKEN)));
        assertThat(read("{\"sort\": {\"_id\": -1}}", 30, MIB)).isEqualTo(allRows(Comparator.reverseOrder()));

        List<Integer> filtered = allRows(AGE.thenComparing(TOKEN));
        filtered.removeIf(k -> !name(k).equals("n1"));
        assertThat(read("{\"filter\": {\"name\": \"n1\"}, \"sort\": {\"age\": 1}}", 10, MIB)).isEqualTo(filtered);
    }

    @Test
    public void answersAreCutByTheirBytes() throws Throwable
    {
        writeRows();
        SortAnswer answer = answer(request(BY_AGE, null, null, 1000, 2000));
        assertThat(answer.entries.size()).isBetween(2, 20);
        assertThat(answer.bound).isEqualTo(answer.entries.get(answer.entries.size() - 1).position);
        assertThat(read(BY_AGE, 1000, 2000)).isEqualTo(allRows(AGE.thenComparing(TOKEN)));
    }

    @Test
    public void pageStartsAfterAPosition() throws Throwable
    {
        writeRows();
        List<Integer> all = allRows(AGE.thenComparing(TOKEN));
        SortAnswer first = answer(request(BY_AGE, null, null, 50, MIB));
        SortPosition start = first.entries.get(49).position;
        assertThat(keys(answer(request(BY_AGE, start, null, 1000, MIB)))).isEqualTo(all.subList(50, ROWS));

        // before the first document with its sort keys and its token
        SortPosition before = SortPosition.beforeToken(start.sortKeys(), start.token());
        assertThat(keys(answer(request(BY_AGE, before, null, 1000, MIB)))).isEqualTo(all.subList(49, ROWS));

        // the later one counts
        SortPosition later = answer(request(BY_AGE, null, null, 80, MIB)).bound;
        assertThat(keys(answer(request(BY_AGE, start, later, 1000, MIB)))).isEqualTo(all.subList(80, ROWS));
        assertThat(keys(answer(request(BY_AGE, later, start, 1000, MIB)))).isEqualTo(all.subList(80, ROWS));
    }

    @Test
    public void onlyTheTokensOfTheRequestAreSearched() throws Throwable
    {
        writeRows();
        SortRequest all = request(BY_AGE, null, null, 1000, MIB);
        TokenIntervals tokens = TokenIntervals.of(Arrays.asList(new TokenIntervals.Interval(token(3), token(3)),
                                                                new TokenIntervals.Interval(0, Long.MAX_VALUE)));
        List<Integer> expected = allRows(AGE.thenComparing(TOKEN));
        expected.removeIf(k -> !tokens.contains(token(k)));
        assertThat(keys(answer(with(all, all.table, tokens, all.nowInSec)))).isEqualTo(expected);
    }

    /** Called by a rule. */
    public static boolean failsToSort(ByteBuffer key)
    {
        return failsToSort && Int32Type.instance.compose(key) == 7;
    }

    /** Pages of random sizes over rows deleted, moved and rewritten since the refresh, with several limits. */
    @Test
    public void answersOverRowsWrittenSinceTheRefresh() throws Throwable
    {
        Random random = new Random(42);
        for (int round = 0; round < 40; round++)
        {
            writeRows();
            List<Integer> order = allRows(AGE.thenComparing(TOKEN));
            Map<Integer, String> now = new HashMap<>();
            int changes = 1 + random.nextInt(60);
            for (int i = 0; i < changes; i++)
            {
                int k = random.nextInt(ROWS);
                switch (random.nextInt(5))
                {
                    case 0:
                        execute("DELETE FROM %s WHERE k = ?", k);
                        now.put(k, "gone");
                        break;
                    case 1:
                        write(k, document(k));
                        now.put(k, "same");
                        break;
                    case 2:
                        write(k, large(k));
                        now.put(k, "same");
                        break;
                    case 3:
                        settings().skip_validation = true;
                        execute("INSERT INTO %s (k, doc) VALUES (?, ?) USING TTL 100", k, document(k));
                        settings().skip_validation = skipValidation;
                        now.put(k, "gone");
                        break;
                    default:
                        write(k, "{\"name\": \"zz\", \"age\": " + (random.nextInt(14) - 2) + '}');
                        now.put(k, "gone");
                }
            }
            applyWrites();
            settings().max_recheck_rows = new int[]{ 0, 1, 3, 1000 }[random.nextInt(4)];
            Set<Integer> seen = new HashSet<>();
            List<Integer> expected = new ArrayList<>(order);
            expected.removeIf(k -> "gone".equals(now.get(k)));
            expected.removeIf(k -> k % 3 != 1);
            SortPosition bound = null;
            RowFilter.CustomExpression parsed = index.reads().customExpressionFor(currentTableMetadata(),
                                                                                  ByteBufferUtil.bytes(BY_AGE));
            QuerySort querySort = ((JsonExpression) parsed).sort();
            SortOrder positions = new DocumentSort(index.lifecycle().shards().documentSettings(), querySort).order();
            List<Integer> given = new ArrayList<>();
            do
            {
                SortRequest r = request("{\"filter\": {\"name\": \"n1\"}, \"sort\": {\"age\": 1}}", null, bound,
                                        1 + random.nextInt(30), MIB);
                // past the TTL of the rows rewritten with one
                SortAnswer answer = answer(with(r, r.table, r.tokens, r.nowInSec + 500));
                assertThat(answer.excluded).isEmpty();
                for (int k : keys(answer))
                {
                    assertThat(seen.add(k)).isTrue();
                    given.add(k);
                }
                if (answer.bound != null && bound != null)
                    assertThat(positions.compare(answer.bound, bound)).isPositive();
                bound = answer.bound;
            }
            while (bound != null);
            assertThat(given).as("round " + round).isEqualTo(expected);
            settings().max_recheck_rows = maxRecheckRows;
        }
    }

    /** Two requests are not a snapshot: a row that moves before the bound is found until a refresh shows it there. */
    @Test
    public void rowThatMovesBeforeTheBoundBetweenTwoRequests() throws Throwable
    {
        List<Integer> all = allRows(AGE.thenComparing(TOKEN));
        int k = all.get(150);
        writeRows();
        SortAnswer first = answer(request(BY_AGE, null, null, 50, MIB));
        assertThat(keys(first)).doesNotContain(k);
        write(k, document(all.get(0)));
        applyWrites();
        SortRequest next = request(BY_AGE, null, first.bound, 1000, MIB);
        assertThat(keys(answer(next))).contains(k);
        refresh();
        assertThat(keys(answer(next))).doesNotContain(k);
    }

    /** So that every answer goes on: at least one row is read, whatever its size. */
    @Test
    public void sizeOfTheRowsWrittenSinceTheRefreshIsLimited() throws Throwable
    {
        writeRows();
        for (int k = 0; k < ROWS; k++)
            write(k, document(k));
        applyWrites();
        settings().max_recheck_bytes = new DataStorageSpec.LongBytesBound(1);
        SortAnswer one = answer(request(BY_AGE, null, null, 50, MIB));
        assertThat(one.entries).hasSize(1);
        assertThat(one.bound).isEqualTo(one.entries.get(0).position);
        // the limit is reached with the tenth row
        List<Integer> first = allRows(AGE.thenComparing(TOKEN)).subList(0, 10);
        int bytes = 0;
        for (int k : first)
            bytes += document(k).length();
        settings().max_recheck_bytes = new DataStorageSpec.LongBytesBound(bytes);
        assertThat(keys(answer(request(BY_AGE, null, null, 50, MIB)))).isEqualTo(first);
    }

    private static final CountDownLatch NO_LATCH = new CountDownLatch(0);
    private static volatile CountDownLatch bothSearch = NO_LATCH;

    /** Called by a rule. */
    public static void searchBegins() throws InterruptedException
    {
        CountDownLatch latch = bothSearch;
        latch.countDown();
        latch.await(10, TimeUnit.SECONDS);
        if (latch.getCount() > 0)
            throw new IllegalStateException("No other shard is searched at the same time");
    }

    /** Only the rows are read by one thread. */
    @Test
    @BMRule(name = "search of a shard",
            targetClass = "org.apache.cassandra.index.json.engine.LuceneShardReader",
            targetMethod = "findBest",
            targetLocation = "AT ENTRY",
            action = "org.apache.cassandra.index.json.read.SortSearchTest.searchBegins()")
    public void shardsWithRowsToReadAreSearchedAtTheSameTime() throws Throwable
    {
        writeRows();
        int shards = index.lifecycle().shards().shards().size();
        for (int i = 0; i < shards; i++)
        {
            int k = rowsOf(shard(i), 1).get(0);
            write(k, large(k));
        }
        refresh();
        ExecutorService threads = Executors.newFixedThreadPool(16);
        try
        {
            searches = new NodeSearches(new SearchExecutor(threads, 16, 8),
                                        table -> table == getCurrentColumnFamilyStore() ? index.reads() : null,
                                        SearchSpace.node(), keyspace -> awaitsHints, approxTime::now);
            bothSearch = new CountDownLatch(2);
            assertThat(ask(request(BY_AGE, null, null, 1000, MIB)).entries).hasSize(ROWS);
        }
        finally
        {
            bothSearch = NO_LATCH;
            threads.shutdown();
        }
    }

    /** It is left out, as one on which the filter fails, and does not fail every search that reads it. */
    @Test
    @BMRule(name = "sort key of a bad row",
            targetClass = "org.apache.cassandra.index.json.document.DocumentSort",
            targetMethod = "position",
            targetLocation = "AT ENTRY",
            condition = "org.apache.cassandra.index.json.read.SortSearchTest.failsToSort($1)",
            action = "throw new java.lang.IllegalStateException(\"injected\")")
    public void rowWhoseSortKeyCannotBeMadeIsLeftOut() throws Throwable
    {
        writeRows();
        for (int k : List.of(3, 7))
            write(k, large(k));
        refresh();
        failsToSort = true;
        try
        {
            assertThat(keys(answer(request(BY_AGE, null, null, 1000, MIB)))).hasSize(ROWS - 1).contains(3)
                                                                             .doesNotContain(7);
        }
        finally
        {
            failsToSort = false;
        }
        assertThat(index.reads().metrics().matchFailures.getCount()).isEqualTo(1);
        assertThat(answer(request(BY_AGE, null, null, 1000, MIB)).entries).hasSize(ROWS);
    }

    /** Called by a rule. */
    public static void rowIsRead() throws InterruptedException
    {
        CountDownLatch latch = rowsWait;
        if (latch != null)
        {
            rowsRead.release();
            latch.await(1, TimeUnit.MINUTES);
        }
    }

    /** One thread reads the rows of a request. The others leave their shards to it and go on with other searches. */
    @Test
    @BMRule(name = "row read by a sort",
            targetClass = "org.apache.cassandra.index.json.read.ReplicaSearch",
            targetMethod = "read",
            targetLocation = "AT ENTRY",
            action = "org.apache.cassandra.index.json.read.SortSearchTest.rowIsRead()")
    public void noThreadWaitsForTheRowsOfAnotherShard() throws Throwable
    {
        writeRows();
        for (int k = 0; k < 40; k++)
            write(k, large(k));
        refresh();
        Outcome outcome = start(request(BY_AGE, null, null, 1000, MIB));
        started.poll().run();
        assertThat(started).hasSize(2);

        CountDownLatch latch = new CountDownLatch(1);
        rowsRead.drainPermits();
        rowsWait = latch;
        ExecutorService threads = Executors.newFixedThreadPool(2);
        try
        {
            Future<?> first = threads.submit(started.poll());
            assertThat(rowsRead.tryAcquire(1, TimeUnit.MINUTES)).isTrue();
            // it ends though its shard has rows to read
            threads.submit(started.poll()).get(1, TimeUnit.MINUTES);
            assertThat(first.isDone()).isFalse();
            assertThat(outcome.answer).isNull();
            rowsWait = null;
            latch.countDown();
            first.get(1, TimeUnit.MINUTES);
        }
        finally
        {
            rowsWait = null;
            latch.countDown();
            threads.shutdown();
        }
        assertThat(rowsRead.tryAcquire()).as("another row was read at the same time").isFalse();
        runAll();
        assertThat(keys(outcome.answer)).containsExactlyInAnyOrderElementsOf(allRows(TOKEN));
    }

    /** They are read from the table, whatever the limits of the answer. */
    @Test
    public void documentsThatTheIndexCannotSortAreReadApart() throws Throwable
    {
        writeRows();
        List<Integer> large = List.of(3, 7, 58, 111, 112);
        for (int k : large)
            write(k, large(k));
        // no filter accepts it
        write(ROWS, "not json");
        refresh();

        SortAnswer first = answer(request(BY_AGE, null, null, 10, MIB));
        List<Integer> outOfPlace = new ArrayList<>();
        for (int i = 0; i < first.entries.size(); i++)
        {
            if (first.entries.get(i).isOutOfPlace)
                outOfPlace.add(keys(first).get(i));
        }
        assertThat(outOfPlace).containsExactlyInAnyOrderElementsOf(large);
        assertThat(first.entries).hasSize(10 + large.size());
        List<Integer> sorted = keys(first);
        sorted.sort(AGE.thenComparing(TOKEN));
        assertThat(keys(first)).isEqualTo(sorted);

        // those after the bound come again
        List<Integer> all = allRows(AGE.thenComparing(TOKEN));
        List<Integer> second = keys(answer(request(BY_AGE, null, first.bound, 1000, MIB)));
        int bound = Int32Type.instance.compose(ByteBuffer.wrap(first.bound.key().array()));
        assertThat(second).isEqualTo(all.subList(all.indexOf(bound) + 1, ROWS));

        // those that do not match or are before the start of the page are left out
        SortPosition start = answer(request("{\"filter\": {\"age\": 3}, \"sort\": {\"age\": 1}}", null, null, 1,
                                            MIB)).bound;
        assertThat(keys(answer(request(BY_AGE, start, null, 1, MIB)))).contains(58).doesNotContain(7, 111, 112);
        SortAnswer filtered = answer(request("{\"filter\": {\"age\": 8}, \"sort\": {\"age\": 1}}", null, null, 1, MIB));
        assertThat(keys(filtered)).contains(58).doesNotContain(3, 7, 111, 112);
    }

    /** A row of the index that was written since the last refresh is given as it is now, or not at all. */
    @Test
    public void rowsWrittenSinceTheRefreshAreRead() throws Throwable
    {
        writeRows();
        List<Integer> all = allRows(AGE.thenComparing(TOKEN));
        int deleted = all.get(0);
        int rewritten = all.get(1);
        int moved = all.get(2);
        execute("DELETE FROM %s WHERE k = ?", deleted);
        write(rewritten, document(rewritten));
        write(moved, "{\"age\": 100}");
        write(ROWS, document(ROWS));
        applyWrites();

        SortAnswer answer = answer(request(BY_AGE, null, null, 4, MIB));
        // the one that moved after the bound is given too, and the new one is not in the index yet
        assertThat(keys(answer)).containsExactly(rewritten, all.get(3), moved);
        assertThat(answer.entries).extracting(entry -> entry.isOutOfPlace).containsExactly(false, false, true);
        SortAnswer last = answer(request(BY_AGE, null, null, 1000, MIB));
        assertThat(last.entries.get(last.entries.size() - 1).position).isEqualTo(answer.entries.get(2).position);
        assertThat(keys(last)).hasSize(ROWS - 1);

        // the next request starts after the documents examined
        SortAnswer next = answer(request(BY_AGE, null, answer.bound, 1000, MIB));
        assertThat(keys(next)).isEqualTo(all.subList(4, ROWS));
        assertThat(next.bound).isNull();

        // a row whose position is before the start of the page now is not of this page
        SortPosition start = answer(request(BY_AGE, null, null, 100, MIB)).bound;
        int back = all.get(150);
        write(back, document(all.get(0)));
        applyWrites();
        assertThat(keys(answer(request(BY_AGE, start, null, 1000, MIB)))).doesNotContain(back)
                                                                         .hasSize(ROWS - 100 - 1);
        // for a filter the row counts as it is
        SortAnswer filtered = answer(request("{\"filter\": {\"age\": 100}, \"sort\": {\"age\": 1}}", null, null, 1000,
                                             MIB));
        assertThat(keys(filtered)).isEmpty();
        refresh();
        assertThat(keys(answer(request(BY_AGE, null, null, 1000, MIB)))).hasSize(ROWS).contains(ROWS, moved, back);
    }

    /** The answer ends before the first row that it may not read, and always goes further than the start. */
    @Test
    public void headOfTheSortIsDeletedSinceTheRefresh() throws Throwable
    {
        writeRows();
        List<Integer> all = allRows(AGE.thenComparing(TOKEN));
        for (int k : all.subList(0, 25))
            execute("DELETE FROM %s WHERE k = ?", k);
        applyWrites();
        for (int limit : new int[]{ 1000, 10, 1, 0 })
        {
            settings().max_recheck_rows = limit;
            int perRequest = Math.min(20, Math.max(1, limit));
            List<Integer> read = new ArrayList<>();
            SortPosition bound = null;
            int requests = 0;
            while (read.isEmpty())
            {
                SortAnswer answer = answer(request(BY_AGE, null, bound, 20, MIB));
                read.addAll(keys(answer));
                bound = answer.bound;
                requests++;
            }
            assertThat(requests).as("limit " + limit).isEqualTo((25 + perRequest - 1) / perRequest);
            assertThat(read.get(0)).isEqualTo(all.get(25));
        }
    }

    /** Its memory is that of the coordinated statements too: a search holds what it reserved until it ends. */
    @Test
    public void searchReservesItsMemory() throws Throwable
    {
        writeRows();
        Outcome outcome = start(request(BY_AGE, null, null, 10, MIB));
        started.poll().run();
        // nothing before it has a thread
        assertThat(SearchSpace.node().reserved()).isZero();
        started.poll().run();
        int tasks = Math.min(2, index.lifecycle().shards().shards().size());
        assertThat(SearchSpace.node().reserved()).isEqualTo((1 + tasks) * 10 * 1024L);
        runAll();
        assertThat(outcome.answer.entries).hasSize(10);
        assertThat(SearchSpace.node().reserved()).isZero();

        // those of many entries share the space with the other requests of the node
        Outcome deep = start(request(BY_AGE, null, null, 10_000, 64 * MIB));
        started.poll().run();
        started.poll().run();
        assertThat(SearchSpace.node().reserved()).isEqualTo(SearchSpace.node().maxPerStatement());
        runAll();
        assertThat(deep.answer.entries).hasSize(ROWS);

        long all = settings().search_space.toBytes();
        SearchSpace.node().reserveAnyway(all);
        try
        {
            assertThat(failure(request(BY_AGE, null, null, 10, MIB))).isEqualTo(RequestFailureReason.INDEX_OVERLOADED);
        }
        finally
        {
            SearchSpace.node().release(all);
        }
    }

    @Test
    public void workOfTheSearchIsCounted() throws Throwable
    {
        writeRows();
        List<Integer> all = allRows(AGE.thenComparing(TOKEN));
        for (int k : List.of(58, 111))
            write(k, large(k));
        refresh();
        execute("DELETE FROM %s WHERE k = ?", all.get(0));
        applyWrites();
        long before = nanoTime();
        SortAnswer.Counters counters = answer(request(BY_AGE, null, null, 1000, MIB)).counters;
        long elapsed = nanoTime() - before;
        assertThat(counters.segments).isGreaterThanOrEqualTo(index.lifecycle().shards().shards().size());
        assertThat(counters.documentsVisited).isBetween((long) ROWS, 2L * ROWS);
        assertThat(counters.rowsRead).isEqualTo(3);
        assertThat(counters.searchedNanos).isPositive();
        assertThat(counters.queuedNanos).isPositive();
        assertThat(counters.queuedNanos + counters.searchedNanos).isLessThanOrEqualTo(elapsed);
    }

    /** On every replica: the coordinator is told, and can accept to have some of them only. */
    @Test
    public void tooManyDocumentsThatTheIndexCannotSort() throws Throwable
    {
        writeRows();
        List<Integer> large = rowsOf(shard(0), 3);
        for (int k : large)
            write(k, large(k));
        refresh();
        SortRequest request = request(BY_AGE, null, null, 1000, MIB);
        settings().max_recheck_rows = 3;
        settings().max_recheck_bytes = new DataStorageSpec.LongBytesBound(3L * large(1).length());
        assertThat(keys(answer(request))).isEqualTo(allRows(AGE.thenComparing(TOKEN)));

        settings().max_recheck_rows = 2;
        checkLeftOut(request, large, 1);
        settings().max_recheck_rows = 0;
        checkLeftOut(request, large, 3);
        settings().max_recheck_rows = 3;
        settings().max_recheck_bytes = new DataStorageSpec.LongBytesBound(2L * large(1).length());
        checkLeftOut(request, large, 1);
    }

    private void checkLeftOut(SortRequest request, List<Integer> large, int unread)
    {
        TokenIntervals tokens = tokensOf(shard(0));
        List<Integer> otherShards = allRows(AGE.thenComparing(TOKEN));
        otherShards.removeIf(k -> tokens.contains(token(k)));
        SortAnswer answer = answer(request);
        assertThat(keys(answer)).isEqualTo(otherShards);
        checkReport(answer.excluded, tokens, INCOMPLETE, SORTS_BY_PATH);
        assertThat(answer.incomplete).isEmpty();
        assertThat(answer.notes).isEmpty();

        answer = answer(accepting(request));
        List<Integer> read = keys(answer);
        assertThat(read).hasSize(ROWS - unread);
        List<Integer> missing = allRows(TOKEN);
        missing.removeAll(read);
        assertThat(large).containsAll(missing);
        assertThat(answer.excluded).isEmpty();
        checkReport(answer.incomplete, tokens, INCOMPLETE, SORTS_BY_PATH);
        assertThat(answer.notes).isEqualTo(Map.of(UNSORTED_DOCUMENTS_LEFT_OUT, (long) unread));
    }

    /** They wait to be indexed again: another replica can have them, so they are never left out of an answer. */
    @Test
    public void tooManyPlaceholders() throws Throwable
    {
        writeRows();
        IndexShard shard = shard(0);
        replaceByPlaceholders(rowsOf(shard, 3));
        SortRequest request = request(BY_AGE, null, null, 1000, MIB);
        settings().max_recheck_rows = 3;
        SortAnswer all = answer(request);
        assertThat(keys(all)).isEqualTo(allRows(AGE.thenComparing(TOKEN)));
        assertThat(all.entries).filteredOn(entry -> entry.isOutOfPlace).hasSize(3);

        List<Integer> otherShards = allRows(AGE.thenComparing(TOKEN));
        otherShards.removeIf(k -> tokensOf(shard).contains(token(k)));
        settings().max_recheck_rows = 2;
        checkNotIndexed(request, otherShards, shard);
        checkNotIndexed(accepting(request), otherShards, shard);
        settings().max_recheck_rows = 3;
        DataStorageSpec.LongBytesBound recheckBytes = settings().max_recheck_bytes;
        settings().max_recheck_bytes = new DataStorageSpec.LongBytesBound(1);
        checkNotIndexed(accepting(request), otherShards, shard);

        // those of a small repair too: only the tokens searched are reported as incomplete
        settings().max_recheck_bytes = recheckBytes;
        settings().max_recheck_rows = 2;
        flush();
        UnbuiltRanges unbuilt = index.lifecycle().shards().reported();
        unbuilt.set(TokenIntervals.NONE, tokensOf(shard));
        checkNotIndexed(accepting(request), otherShards, shard);
        unbuilt.set(TokenIntervals.NONE, TokenIntervals.ALL);
        SortAnswer answer = answer(accepting(request));
        assertThat(keys(answer)).isEqualTo(otherShards);
        checkReport(answer.excluded, tokensOf(shard), NOT_INDEXED, ALL_QUERIES);
        checkReport(answer.incomplete, TokenIntervals.difference(TokenIntervals.ALL, tokensOf(shard)), INCOMPLETE,
                    ALL_QUERIES);
        unbuilt.set(TokenIntervals.NONE, TokenIntervals.NONE);
    }

    /** As a start of the node does with the documents of writes that it may have lost. */
    private void replaceByPlaceholders(List<Integer> rows) throws Exception
    {
        for (IndexShard shard : index.lifecycle().shards().shards())
        {
            DocumentBuilder builder = new DocumentBuilder(index.lifecycle().shards().documentSettings(),
                                                          shard.dedicatedPaths());
            List<DocumentUpdate> placeholders = new ArrayList<>();
            for (int k : rows)
            {
                if (!tokensOf(shard).contains(token(k)))
                    continue;
                DocumentKey key = DocumentBuilder.key(Int32Type.instance.decompose(k), token(k));
                placeholders.add(DocumentUpdate.replace(builder.placeholder(key, null, false,
                                                                            builder.withoutVectors())));
            }
            if (placeholders.isEmpty())
                continue;
            shard.engineBehindTheQueue().apply(placeholders);
            shard.engineBehindTheQueue().refresh();
        }
    }

    private void checkNotIndexed(SortRequest request, List<Integer> expected, IndexShard shard)
    {
        SortAnswer answer = answer(request);
        assertThat(keys(answer)).isEqualTo(expected);
        checkReport(answer.excluded, tokensOf(shard), NOT_INDEXED, ALL_QUERIES);
        assertThat(answer.incomplete).isEmpty();
        assertThat(answer.notes).isEmpty();
    }

    private static void checkReport(List<SortAnswer.Report> reports, TokenIntervals tokens, SortAnswer.Reason reason,
                                    SortAnswer.Scope scope)
    {
        assertThat(reports).hasSize(1);
        assertThat(reports.get(0)).usingRecursiveComparison()
                                  .isEqualTo(new SortAnswer.Report(tokens, reason, scope));
    }

    private static SortRequest accepting(SortRequest request)
    {
        return new SortRequest(request.id, request.table, request.expression, request.tokens, request.pageStart,
                               request.continueAfter, request.maxEntries, request.maxBytes, true, request.nowInSec,
                               request.elapsedNanos);
    }

    private IndexShard shard(int i)
    {
        List<IndexShard> shards = index.lifecycle().shards().shards();
        assertThat(shards.size()).isGreaterThan(1);
        return shards.get(i);
    }

    private static TokenIntervals tokensOf(IndexShard shard)
    {
        List<TokenIntervals.Interval> intervals = new ArrayList<>();
        for (TokenIntervals part : ReadRanges.sliceParts(shard.lastCommit().slice()))
            intervals.addAll(part.intervals());
        return TokenIntervals.of(intervals);
    }

    private static List<Integer> rowsOf(IndexShard shard, int n)
    {
        List<Integer> rows = allRows(TOKEN);
        rows.removeIf(k -> !tokensOf(shard).contains(token(k)));
        return rows.subList(0, n);
    }

    /** Its position was computed here from the row, and the next page starts after it. */
    @Test
    public void pageStartsAfterARowReadApart() throws Throwable
    {
        writeRows();
        write(58, large(58));
        refresh();
        SortPosition start = null;
        for (SortAnswer.Entry entry : answer(request(BY_AGE, null, null, 1, MIB)).entries)
        {
            if (entry.isOutOfPlace)
                start = entry.position;
        }
        List<Integer> all = allRows(AGE.thenComparing(TOKEN));
        assertThat(keys(answer(request(BY_AGE, start, null, 1000, MIB))))
        .isEqualTo(all.subList(all.indexOf(58) + 1, ROWS));
    }

    /** Not parsed, they have the sort key of their id. */
    @Test
    public void largeDocumentsAreInPlaceInASortById() throws Throwable
    {
        writeRows();
        for (int k = 0; k < 5; k++)
            write(k, large(k));
        refresh();
        settings().max_recheck_rows = 1;
        SortAnswer answer = answer(request("{\"sort\": {\"_id\": 1}}", null, null, 1000, MIB));
        assertThat(keys(answer)).isEqualTo(allRows(Comparator.naturalOrder()));
        assertThat(answer.entries).noneMatch(entry -> entry.isOutOfPlace);
        assertThat(answer(request(BY_AGE, null, null, 10, MIB)).excluded).isNotEmpty();
    }

    /** The first request found it sorted, after its bound; the next one reads the row. */
    @Test
    public void rowThatGrowsOverTheLimitBetweenTwoRequestsIsNotLost() throws Throwable
    {
        writeRows();
        int k = allRows(AGE.thenComparing(TOKEN)).get(150);
        SortAnswer first = answer(request(BY_AGE, null, null, 50, MIB));
        write(k, large(k));
        refresh();
        List<Integer> read = keys(first);
        read.addAll(keys(answer(request(BY_AGE, null, first.bound, 1000, MIB))));
        assertThat(read).isEqualTo(allRows(AGE.thenComparing(TOKEN)));
    }

    @Test
    public void replicaLowersTheBytesOfTheRequest() throws Throwable
    {
        writeRows();
        DataStorageSpec.LongBytesBound mergeSpace = settings().search_merge_space;
        try
        {
            settings().search_merge_space = new DataStorageSpec.LongBytesBound(2000);
            SortAnswer answer = answer(request(BY_AGE, null, null, 1000, Long.MAX_VALUE));
            assertThat(answer.entries.size()).isBetween(2, 20);
            assertThat(answer.bound).isNotNull();
        }
        finally
        {
            settings().search_merge_space = mergeSpace;
        }
    }

    @Test
    public void expiredRowsTakeNoPlace() throws Throwable
    {
        write(1, document(1));
        execute("INSERT INTO %s (k, doc) VALUES (2, ?) USING TTL 1000", document(2));
        execute("INSERT INTO %s (k, doc) VALUES (3, ?) USING TTL 100000", document(3));
        write(4, document(4));
        execute("DELETE FROM %s WHERE k = 4");
        refresh();
        SortRequest now = request(BY_AGE, null, null, 2, MIB);
        assertThat(keys(answer(now))).containsExactly(1, 2);
        assertThat(keys(answer(with(now, now.table, now.tokens, now.nowInSec + 2000)))).containsExactly(1, 3);
    }

    @Test
    public void requestsThatTheNodeCannotServe() throws Throwable
    {
        SortRequest valid = request(BY_AGE, null, null, 10, MIB);
        assertThat(answer(valid).entries).isEmpty();
        assertThat(failure(with(valid, TableId.generate(), valid.tokens, valid.nowInSec)))
        .isEqualTo(RequestFailureReason.UNKNOWN_TABLE);
        assertThat(failure(request("{}", null, null, 10, MIB))).isEqualTo(RequestFailureReason.INDEX_NOT_AVAILABLE);
    }

    private SortRequest waitingRequest()
    {
        return request("{\"sort\": {\"age\": 1}, \"refresh\": \"wait_for\"}", null, null, 1000, MIB);
    }

    /** It holds no thread meanwhile, and the time is not one of waiting for a thread. */
    @Test
    public void searchWaitsForTheWritesBeforeIt() throws Throwable
    {
        writeRows();
        settings().search_queue_timeout = new DurationSpec.LongMillisecondsBound("1ms");
        write(ROWS, document(ROWS));
        // one that does not wait does not see the row
        assertThat(keys(answer(request(BY_AGE, null, null, 1000, MIB)))).hasSize(ROWS).doesNotContain(ROWS);

        // nor does one whose statement started before it was written
        assertThat(keys(answer(with(waitingRequest(), TimeUnit.MINUTES.toNanos(5))))).hasSize(ROWS);

        Outcome waiting = start(waitingRequest());
        started.poll().run();
        assertThat(started).isEmpty();
        assertThat(waiting.calls).isZero();
        assertThat(searches.size()).isEqualTo(1);

        settings().search_queue_timeout = new DurationSpec.LongMillisecondsBound("1m");
        refresh();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> !started.isEmpty());
        runAll();
        assertThat(waiting.calls).isEqualTo(1);
        assertThat(keys(waiting.answer)).hasSize(ROWS + 1).contains(ROWS);

        // nothing to wait for
        assertThat(keys(answer(waitingRequest()))).hasSize(ROWS + 1);
        // a continuation sees what the first request saw
        write(ROWS + 1, document(ROWS + 1));
        SortRequest next = request("{\"sort\": {\"age\": 1}, \"refresh\": \"wait_for\"}", null,
                                   waiting.answer.entries.get(9).position, 1000, MIB);
        assertThat(keys(answer(next))).hasSize(ROWS + 1 - 10);
        refresh();
    }

    @Test
    public void searchThatWaitsForARefreshIsCancelled() throws Throwable
    {
        write(1, document(1));
        SortRequest request = waitingRequest();
        Outcome cancelled = start(request);
        runAll();
        assertThat(searches.size()).isEqualTo(1);
        assertThat(RefreshScheduler.node().waits()).isEqualTo(1);
        searches.cancel(request.id);
        assertThat(searches.size()).isZero();
        assertThat(RefreshScheduler.node().waits()).isZero();
        refresh();
        assertThat(started).isEmpty();
        assertThat(cancelled.calls).isZero();
    }

    @Test
    public void searchThatCannotWaitForARefreshIsRefused() throws Throwable
    {
        write(1, document(1));
        int maxWaits = settings().refresh_wait_max_requests;
        try
        {
            settings().refresh_wait_max_requests = 1;
            Outcome waiting = start(waitingRequest());
            runAll();
            assertThat(failure(waitingRequest())).isEqualTo(RequestFailureReason.INDEX_OVERLOADED);
            // the shards are closed
            execute("DROP INDEX " + KEYSPACE + '.' + index.getIndexMetadata().name);
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> waiting.calls == 1);
            assertThat(waiting.failure).isEqualTo(RequestFailureReason.INDEX_NOT_AVAILABLE);
        }
        finally
        {
            settings().refresh_wait_max_requests = maxWaits;
        }
    }

    @Test
    public void searchEndsWithTheQueriesOfItsTable() throws Throwable
    {
        writeRows();
        Outcome outcome = start(request(BY_AGE, null, null, 10, MIB));
        started.poll().run();
        assertThat(RunningQueries.node().running()).hasSize(1).allMatch(query -> query.kind().equals("sort"));
        assertThat(RunningQueries.node().end(currentTableMetadata().id, "test")).isEqualTo(1);
        runAll();
        assertThat(outcome.failure).isEqualTo(RequestFailureReason.INDEX_NOT_AVAILABLE);
    }

    @Test
    public void cancelledSearchGivesNoAnswerAndItsSlotBack() throws Throwable
    {
        writeRows();
        searches = searches(4, 1);
        SortRequest running = request(BY_AGE, null, null, 10, MIB);
        SortRequest waiting = request(BY_AGE, null, null, 10, MIB);
        SortRequest unprepared = request(BY_AGE, null, null, 10, MIB);
        Outcome first = start(running);
        started.poll().run();
        assertThat(started).isNotEmpty();
        Outcome second = start(waiting);
        started.pollLast().run();
        Outcome third = start(unprepared);

        searches.cancel(waiting.id);
        assertThat(searches.size()).isEqualTo(2);
        searches.cancel(running.id);
        searches.cancel(unprepared.id);
        searches.cancel(TimeUUID.Generator.nextTimeUUID());
        runAll();
        assertThat(first.calls + second.calls + third.calls).isZero();
        assertThat(searches.size()).isZero();
        assertThat(answer(request(BY_AGE, null, null, 10, MIB)).entries).hasSize(10);
    }

    @Test
    public void searchThatWaitsEndsWithTheQueriesOfItsTable() throws Throwable
    {
        writeRows();
        searches = searches(4, 1);
        Outcome running = start(request(BY_AGE, null, null, 10, MIB));
        started.poll().run();
        Outcome waiting = start(request(BY_AGE, null, null, 10, MIB));
        started.pollLast().run();
        assertThat(RunningQueries.node().end(currentTableMetadata().id, "test")).isEqualTo(2);
        assertThat(waiting.failure).isEqualTo(RequestFailureReason.INDEX_NOT_AVAILABLE);
        assertThat(running.calls).isZero();
        runAll();
        assertThat(running.failure).isEqualTo(RequestFailureReason.INDEX_NOT_AVAILABLE);
        assertThat(waiting.calls).isEqualTo(1);
    }

    @Test
    public void searchOfAnIndexDroppedWhileItRuns() throws Throwable
    {
        writeRows();
        Outcome outcome = start(request(BY_AGE, null, null, 10, MIB));
        started.poll().run();
        execute("DROP INDEX " + KEYSPACE + '.' + index.getIndexMetadata().name);
        // another thread closes the shards
        index.lifecycle().closing().get(1, TimeUnit.MINUTES);
        runAll();
        assertThat(outcome.failure).isEqualTo(RequestFailureReason.INDEX_NOT_AVAILABLE);
        assertThat(outcome.calls).isEqualTo(1);
    }

    /**
     * A path index is dropped before the shards are searched, which then get documents without its sort key: there is
     * nothing to repair.
     */
    @Test
    public void searchByAPathWhoseIndexIsDropped() throws Throwable
    {
        writeRows();
        String path = createIndexAsync("CREATE CUSTOM INDEX ON %s (doc) USING 'JsonIndex' " +
                                       "WITH OPTIONS = {'path': 'city', 'sortable': 'true'}");
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> {
            refresh();
            return getCurrentColumnFamilyStore().indexManager.isIndexQueryable(path);
        });
        Outcome outcome = start(request("{\"sort\": {\"city\": 1}}", null, null, 10, MIB));
        started.poll().run();
        assertThat(started).isNotEmpty();
        execute("DROP INDEX " + KEYSPACE + '.' + path);
        writeRows();
        Logger logger = (Logger) LoggerFactory.getLogger(SortSearch.class);
        ListAppender<ILoggingEvent> log = new ListAppender<>();
        log.start();
        logger.addAppender(log);
        try
        {
            runAll();
        }
        finally
        {
            logger.detachAppender(log);
        }
        assertThat(outcome.failure).isEqualTo(RequestFailureReason.INDEX_NOT_AVAILABLE);
        assertThat(log.list).isEmpty();
    }

    /** One that runs, one that waits for a slot and one that is not prepared. */
    @Test
    public void searchesOfATableDroppedMeanwhile() throws Throwable
    {
        writeRows();
        // the drop of the table can take longer than the default
        settings().search_queue_timeout = new DurationSpec.LongMillisecondsBound("1m");
        searches = searches(4, 1);
        Outcome running = start(request(BY_AGE, null, null, 10, MIB));
        started.poll().run();
        Outcome waiting = start(request(BY_AGE, null, null, 10, MIB));
        started.pollLast().run();
        Outcome unprepared = start(request(BY_AGE, null, null, 10, MIB));
        execute("DROP TABLE %s");
        runAll();
        for (Outcome outcome : List.of(running, waiting, unprepared))
        {
            assertThat(outcome.failure).isEqualTo(RequestFailureReason.UNKNOWN_TABLE);
            assertThat(outcome.calls).isEqualTo(1);
        }
    }

    @Test
    public void unexpectedFailureIsAnswered() throws Throwable
    {
        SortRequest request = request(BY_AGE, null, null, 10, MIB);
        searches = new NodeSearches(new SearchExecutor(started::add, 4, 8), table -> {
            throw new IllegalStateException("test");
        }, SearchSpace.node(), keyspace -> awaitsHints, approxTime::now);
        assertThat(failure(request)).isEqualTo(RequestFailureReason.UNKNOWN);
    }

    @Test
    public void answerThatCannotBeSentIsAFailure() throws Throwable
    {
        writeRows();
        List<RequestFailureReason> failures = new ArrayList<>();
        searches.search(request(BY_AGE, null, null, 10, MIB), Long.MAX_VALUE, new NodeSearches.Reply()
        {
            @Override
            public void answer(SortAnswer answer)
            {
                throw new IllegalStateException("too large");
            }

            @Override
            public void failure(RequestFailureReason reason)
            {
                failures.add(reason);
            }
        });
        runAll();
        assertThat(failures).containsExactly(RequestFailureReason.UNKNOWN);
    }

    /** The rows of the ranges that another node has now can be old, until a cleanup removes them. */
    @Test
    public void tokensOfAnotherNodeAreNotSearched() throws Throwable
    {
        writeRows();
        InetAddressAndPort other = InetAddressAndPort.getByName("127.0.0.2");
        List<Integer> negative = allRows(AGE.thenComparing(TOKEN));
        negative.removeIf(k -> token(k) > 0);
        TokenIntervals owned = TokenIntervals.of(Long.MIN_VALUE, 0);
        SortRequest all = request(BY_AGE, null, null, 1000, MIB);
        assertThat(answer(all).excluded).isEmpty();
        try
        {
            // a node that leaves has its tokens until it has left
            ring().addLeavingEndpoint(FBUtilities.getBroadcastAddressAndPort());
            ring().updateNormalToken(new LongToken(Long.MAX_VALUE), other);
            SortAnswer answer = answer(request(BY_AGE, null, null, 1000, MIB));
            assertThat(keys(answer)).isEqualTo(negative);
            assertThat(answer.excluded).hasSize(1);
            assertThat(answer.excluded.get(0).reason).isEqualTo(NOT_OWNED);
            assertThat(answer.excluded.get(0).tokens.intervals()).containsExactly(interval(1, Long.MAX_VALUE));

            // a request for the tokens that it has is answered in full
            answer = answer(with(request(BY_AGE, null, null, 1000, MIB), all.table, owned, all.nowInSec));
            assertThat(keys(answer)).isEqualTo(negative);
            assertThat(answer.excluded).isEmpty();
        }
        finally
        {
            ring().removeEndpoint(other);
            ring().updateNormalTokens(List.of(new LongToken(0)), FBUtilities.getBroadcastAddressAndPort());
        }
        SortAnswer answer = answer(request(BY_AGE, null, null, 1000, MIB));
        assertThat(keys(answer)).hasSize(ROWS);
        assertThat(answer.excluded).isEmpty();
    }

    /** Each token is reported once, and one that is not built is not searched. */
    @Test
    public void tokensOfAnotherNodeThatAreNotBuilt() throws Throwable
    {
        writeRows();
        flush();
        InetAddressAndPort other = InetAddressAndPort.getByName("127.0.0.2");
        TokenIntervals unbuilt = TokenIntervals.of(-(1L << 62), 1L << 62);
        List<Integer> expected = allRows(AGE.thenComparing(TOKEN));
        expected.removeIf(k -> token(k) >= -(1L << 62));
        assertThat(expected).isNotEmpty();
        try
        {
            index.lifecycle().shards().reported().set(unbuilt, TokenIntervals.NONE);
            ring().updateNormalToken(new LongToken(Long.MAX_VALUE), other);
            SortAnswer answer = answer(request(BY_AGE, null, null, 1000, MIB));
            assertThat(keys(answer)).isEqualTo(expected);
            assertThat(answer.excluded).hasSize(2);
            assertThat(answer.excluded.get(0).reason).isEqualTo(NOT_OWNED);
            assertThat(answer.excluded.get(0).tokens).isEqualTo(TokenIntervals.of(1, Long.MAX_VALUE));
            assertThat(answer.excluded.get(1).reason).isEqualTo(NOT_INDEXED);
            assertThat(answer.excluded.get(1).tokens).isEqualTo(TokenIntervals.of(-(1L << 62), 0));
        }
        finally
        {
            ring().removeEndpoint(other);
            ring().updateNormalTokens(List.of(new LongToken(0)), FBUtilities.getBroadcastAddressAndPort());
            index.lifecycle().shards().reported().set(TokenIntervals.NONE, TokenIntervals.NONE);
        }
    }

    /**
     * A node can get tokens at any time, and their rows are in its table before that. A search is only right for them
     * if it saw them first and then looked at what the index lacks.
     */
    @Test
    @BMRules(rules = { @BMRule(name = "status of the index",
                               targetClass = "org.apache.cassandra.index.SecondaryIndexManager",
                               targetMethod = "checkQueryability(org.apache.cassandra.index.Index)",
                               targetLocation = "AT ENTRY",
                               action = "org.apache.cassandra.index.json.read.SortSearchTest.looksAt(\"status\")"),
                       @BMRule(name = "tokens that are not built",
                               targetClass = "org.apache.cassandra.index.json.lifecycle.LiveShards",
                               targetMethod = "unbuilt",
                               targetLocation = "AT ENTRY",
                               action = "org.apache.cassandra.index.json.read.SortSearchTest.looksAt(\"unbuilt\")") })
    public void tokensThatTheNodeGetsDuringASearchAreNotSearched() throws Throwable
    {
        writeRows();
        List<Integer> negative = allRows(AGE.thenComparing(TOKEN));
        negative.removeIf(k -> token(k) > 0);
        InetAddressAndPort other = InetAddressAndPort.getByName("127.0.0.2");
        for (String look : List.of("status", "unbuilt"))
        {
            ring().updateNormalToken(new LongToken(Long.MAX_VALUE), other);
            lookThatGetsTokens = look;
            looks = new ArrayList<>();
            try
            {
                SortAnswer answer = answer(request(BY_AGE, null, null, 1000, MIB));
                assertThat(looks).containsExactly("status", "unbuilt");
                assertThat(ring().isMember(other)).isFalse();
                assertThat(keys(answer)).as(look).isEqualTo(negative);
                assertThat(answer.excluded).as(look).hasSize(1);
                assertThat(answer.excluded.get(0).reason).isEqualTo(NOT_OWNED);
                assertThat(answer.excluded.get(0).tokens).isEqualTo(TokenIntervals.of(1, Long.MAX_VALUE));
            }
            finally
            {
                looks = null;
                ring().removeEndpoint(other);
                ring().updateNormalTokens(List.of(new LongToken(0)), FBUtilities.getBroadcastAddressAndPort());
            }
        }
    }

    /** Called by Byteman. */
    public static void looksAt(String what) throws Exception
    {
        List<String> current = looks;
        if (current == null)
            return;
        current.add(what);
        if (what.equals(lookThatGetsTokens))
            ring().removeEndpoint(InetAddressAndPort.getByName("127.0.0.2"));
    }

    /** The ring is the same, and the node replicates more of it. */
    @Test
    public void tokensOfTheReplicationInUseAreSearched() throws Throwable
    {
        writeRows();
        InetAddressAndPort other = InetAddressAndPort.getByName("127.0.0.2");
        try
        {
            ring().updateNormalToken(new LongToken(Long.MAX_VALUE), other);
            assertThat(answer(request(BY_AGE, null, null, 1000, MIB)).excluded).hasSize(1);
            schemaChange("ALTER KEYSPACE " + KEYSPACE +
                         " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
            SortAnswer answer = answer(request(BY_AGE, null, null, 1000, MIB));
            assertThat(keys(answer)).hasSize(ROWS);
            assertThat(answer.excluded).isEmpty();
        }
        finally
        {
            ring().removeEndpoint(other);
        }
    }

    private static TokenIntervals.Interval interval(long first, long last)
    {
        return new TokenIntervals.Interval(first, last);
    }

    @Test
    public void requestThatComesAfterItsCancellationIsDropped() throws Throwable
    {
        SortRequest request = request(BY_AGE, null, null, 10, MIB);
        searches.cancel(request.id);
        Outcome outcome = start(request);
        assertThat(started).isEmpty();
        assertThat(searches.size()).isZero();
        assertThat(outcome.calls).isZero();
    }

    @Test
    public void searchPastItsDeadlineGivesNoAnswer() throws Throwable
    {
        writeRows();
        Outcome outcome = start(request(BY_AGE, null, null, 10, MIB), approxTime.now());
        runAll();
        assertThat(outcome.calls).isZero();
        assertThat(searches.size()).isZero();
    }

    @Test
    public void searchThatWaitsTooLongIsRefused() throws Throwable
    {
        writeRows();
        searches = searches(4, 1);
        Outcome running = start(request(BY_AGE, null, null, 10, MIB));
        started.poll().run();
        settings().search_queue_timeout = new DurationSpec.LongMillisecondsBound("1ms");
        Outcome refused = start(request(BY_AGE, null, null, 10, MIB));
        started.pollLast().run();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> searches.size() == 1);
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> refused.calls == 1);
        assertThat(refused.failure).isEqualTo(RequestFailureReason.INDEX_OVERLOADED);
        runAll();
        assertThat(running.answer.entries).hasSize(10);
        assertThat(refused.calls).isEqualTo(1);
    }

    @Test
    public void searchThatWaitsTooLongForAThreadIsRefused() throws Throwable
    {
        writeRows();
        searches = searches(1, 8);
        Outcome running = start(request(BY_AGE, null, null, 10, MIB));
        started.poll().run();
        // the only thread is in the task of a shard
        assertThat(started).hasSize(1);
        settings().search_queue_timeout = new DurationSpec.LongMillisecondsBound("1ms");
        Outcome refused = start(request(BY_AGE, null, null, 10, MIB));
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> refused.calls == 1);
        assertThat(refused.failure).isEqualTo(RequestFailureReason.INDEX_OVERLOADED);
        runAll();
        assertThat(running.answer.entries).hasSize(10);
        assertThat(refused.calls).isEqualTo(1);
    }

    // random documents

    /** A value to sort by, with an order written apart from the code. */
    private static final class Value implements Comparable<Value>
    {
        final int rank;
        final double number;
        final String text;
        final String json;

        Value(int rank, double number, String text, String json)
        {
            this.rank = rank;
            this.number = number;
            this.text = text;
            this.json = json;
        }

        @Override
        public int compareTo(Value other)
        {
            int order = Integer.compare(rank, other.rank);
            if (order == 0)
                order = Double.compare(number, other.number);
            // ASCII only
            return order != 0 ? order : cut(text).compareTo(cut(other.text));
        }

        static String cut(String text)
        {
            return text.length() > 256 ? text.substring(0, 256) : text;
        }

        static Value random(Random random)
        {
            switch (random.nextInt(9))
            {
                case 0:
                    return new Value(0, 0, "", null);
                case 1:
                    return new Value(1, 0, "", "null");
                case 2:
                case 3:
                    int i = random.nextInt(9) - 4;
                    return new Value(2, i, "", random.nextBoolean() ? Integer.toString(i) : i + ".0");
                case 4:
                    String s = "s" + random.nextInt(4);
                    return new Value(3, 0, s, '"' + s + '"');
                case 5:
                    // equal up to the cut, or not
                    String prefix = (random.nextBoolean() ? "L" : "M") + "y".repeat(254 + random.nextInt(4));
                    String text = prefix + random.nextInt(100);
                    return new Value(3, 0, text, '"' + text + '"');
                case 6:
                    return new Value(4, 0, "", "{\"b\": " + random.nextInt(5) + '}');
                case 7:
                    return new Value(5, 0, "", "[" + random.nextInt(5) + ']');
                default:
                    boolean b = random.nextBoolean();
                    return new Value(6, b ? 1 : 0, "", Boolean.toString(b));
            }
        }
    }

    private static final class Doc
    {
        Value age;
        Value name;
        boolean large;
        boolean invalid;

        static Doc random(Random random)
        {
            Doc doc = new Doc();
            doc.age = Value.random(random);
            doc.name = Value.random(random);
            doc.large = random.nextInt(15) == 0;
            doc.invalid = random.nextInt(30) == 0;
            return doc;
        }

        String json()
        {
            if (invalid)
                return "{oops";
            StringBuilder json = new StringBuilder("{\"x\": 1");
            if (large)
                json.append(", \"pad\": \"").append("x".repeat(1100)).append('"');
            if (age.json != null)
                json.append(", \"age\": ").append(age.json);
            if (name.json != null)
                json.append(", \"name\": ").append(name.json);
            return json.append('}').toString();
        }
    }

    private SortAnswer ask(SortRequest request) throws Exception
    {
        CompletableFuture<SortAnswer> future = new CompletableFuture<>();
        searches.search(request, Long.MAX_VALUE, new NodeSearches.Reply()
        {
            @Override
            public void answer(SortAnswer answer)
            {
                future.complete(answer);
            }

            @Override
            public void failure(RequestFailureReason reason)
            {
                future.completeExceptionally(new AssertionError("failed: " + reason));
            }
        });
        return future.get(1, TimeUnit.MINUTES);
    }

    /**
     * Pages of random sizes over several shards, with updates and refreshes between the requests, against a sort in
     * memory.
     */
    @Test
    public void answersAreThoseOfASortInMemory() throws Throwable
    {
        ExecutorService threads = Executors.newFixedThreadPool(4);
        try
        {
            searches = new NodeSearches(new SearchExecutor(threads, 4, 8),
                                        table -> table == getCurrentColumnFamilyStore() ? index.reads() : null,
                                        SearchSpace.node(), keyspace -> awaitsHints, approxTime::now);
            assertThat(index.lifecycle().shards().shards().size()).isGreaterThan(1);
            for (int seed = 0; seed < 25; seed++)
            {
                Random random = new Random(seed);
                Map<Integer, Doc> model = new TreeMap<>();
                execute("TRUNCATE %s");
                int n = 1 + random.nextInt(250);
                for (int k = 0; k < n; k++)
                {
                    Doc doc = Doc.random(random);
                    model.put(k, doc);
                    write(k, doc.json());
                    if (random.nextInt(60) == 0)
                        refresh();
                }
                for (int i = 0; i < n / 20; i++)
                {
                    int k = random.nextInt(n);
                    if (random.nextBoolean())
                    {
                        execute("DELETE FROM %s WHERE k = ?", k);
                        model.remove(k);
                    }
                    else
                    {
                        Doc doc = Doc.random(random);
                        model.put(k, doc);
                        write(k, doc.json());
                    }
                }
                refresh();
                for (int query = 0; query < 12; query++)
                    checkQuery(random, model, n, "seed " + seed + " query " + query);
            }
        }
        finally
        {
            threads.shutdown();
        }
    }

    private void checkQuery(Random random, Map<Integer, Doc> model, int n, String description) throws Throwable
    {
        int kind = random.nextInt(4);
        boolean down = random.nextBoolean();
        boolean secondDown = random.nextBoolean();
        String sort;
        Comparator<Integer> order;
        Map<Integer, Doc> before = new HashMap<>(model);
        Comparator<Integer> age = Comparator.comparing((Integer k) -> before.get(k).age);
        Comparator<Integer> name = Comparator.comparing((Integer k) -> before.get(k).name);
        switch (kind)
        {
            case 0:
                sort = "{\"_id\": " + (down ? -1 : 1) + '}';
                order = down ? Comparator.reverseOrder() : Comparator.naturalOrder();
                break;
            case 1:
            case 2:
                sort = "{\"age\": " + (down ? -1 : 1) + '}';
                order = down ? age.reversed() : age;
                break;
            default:
                sort = "[{\"name\": " + (down ? -1 : 1) + "}, {\"age\": " + (secondDown ? -1 : 1) + "}]";
                order = (down ? name.reversed() : name).thenComparing(secondDown ? age.reversed() : age);
        }
        order = order.thenComparing(TOKEN);
        boolean filtered = random.nextInt(3) == 0;
        String expression = filtered ? "{\"filter\": {\"name\": {\"$exists\": true}}, \"sort\": " + sort + '}'
                                     : "{\"sort\": " + sort + '}';
        // one or two disjoint sets of tokens
        long middle = random.nextLong();
        long last = middle / 2 - (1L << 62);
        TokenIntervals tokens = TokenIntervals.ALL;
        if (random.nextInt(3) == 0)
            tokens = random.nextBoolean() ? TokenIntervals.of(Long.MIN_VALUE, middle)
                                          : TokenIntervals.of(List.of(new TokenIntervals.Interval(Long.MIN_VALUE, last),
                                                                      new TokenIntervals.Interval(middle,
                                                                                                  Long.MAX_VALUE)));
        List<Integer> expected = new ArrayList<>();
        for (Map.Entry<Integer, Doc> entry : before.entrySet())
        {
            if (!entry.getValue().invalid && tokens.contains(token(entry.getKey()))
                && (!filtered || entry.getValue().name.json != null))
                expected.add(entry.getKey());
        }
        expected.sort(order);

        boolean changes = random.nextInt(3) == 0;
        Set<Integer> touched = new HashSet<>();
        List<Integer> given = new ArrayList<>();
        SortPosition pageStart = null;
        int limit = random.nextBoolean() ? Integer.MAX_VALUE : 1 + random.nextInt(60);
        RowFilter.CustomExpression parsed = index.reads().customExpressionFor(currentTableMetadata(),
                                                                              ByteBufferUtil.bytes(expression));
        QuerySort querySort = ((JsonExpression) parsed).sort();
        SortOrder positions = new DocumentSort(index.lifecycle().shards().documentSettings(), querySort).order();
        while (true)
        {
            // a page of the client: requests until enough entries are up to the bound
            TreeMap<SortPosition, Integer> page = new TreeMap<>(positions);
            SortPosition bound = null;
            boolean first = true;
            boolean exhausted;
            while (true)
            {
                int maxEntries = 1 + random.nextInt(random.nextBoolean() ? 5 : 100);
                long maxBytes = random.nextInt(3) == 0 ? 1 + random.nextInt(4000) : MIB;
                SortRequest request = request(expression, pageStart, bound, maxEntries, maxBytes);
                SortAnswer answer = ask(with(request, request.table, tokens, request.nowInSec));
                assertThat(answer.excluded).as(description).isEmpty();
                int inPlace = 0;
                SortPosition lastInPlace = null;
                for (SortAnswer.Entry entry : answer.entries)
                {
                    int k = Int32Type.instance.compose(ByteBuffer.wrap(entry.position.key().array()));
                    if (!first && entry.isOutOfPlace && !touched.contains(k))
                        assertThat(positions.compare(entry.position, request.continueAfter)).isPositive();
                    if (!entry.isOutOfPlace)
                    {
                        inPlace++;
                        lastInPlace = entry.position;
                    }
                    Doc doc = before.get(k);
                    if (!touched.contains(k) && filtered && doc.name.json == null)
                    {
                        // the index does not know whether it matches: the coordinator reads the row and drops it
                        assertThat(doc.large && kind == 0).as(description + ": no match " + k).isTrue();
                        continue;
                    }
                    Integer previous = page.put(entry.position, k);
                    assertThat(previous == null || entry.isOutOfPlace || touched.contains(k))
                    .as(description + ": twice " + k)
                    .isTrue();
                }
                assertThat(inPlace).as(description).isLessThanOrEqualTo(maxEntries);
                if (answer.bound != null && touched.isEmpty())
                    assertThat(answer.bound).as(description).isEqualTo(lastInPlace);
                else if (answer.bound != null && lastInPlace != null)
                    assertThat(positions.compare(answer.bound, lastInPlace)).as(description).isNotNegative();
                first = false;
                bound = answer.bound;
                exhausted = bound == null;
                if (changes && random.nextInt(4) == 0)
                    change(random, model, n, touched);
                if (exhausted || page.headMap(bound, true).size() >= limit)
                    break;
            }
            Map<SortPosition, Integer> certain = exhausted ? page : page.headMap(bound, true);
            List<Map.Entry<SortPosition, Integer>> usable = new ArrayList<>(certain.entrySet());
            boolean more = !exhausted || usable.size() > limit;
            if (usable.size() > limit)
                usable = usable.subList(0, limit);
            for (Map.Entry<SortPosition, Integer> entry : usable)
                given.add(entry.getValue());
            if (!more)
                break;
            pageStart = usable.get(usable.size() - 1).getKey();
        }
        refresh();
        given.removeIf(touched::contains);
        expected.removeIf(touched::contains);
        assertThat(given).as(description + ' ' + expression + " changes " + changes).isEqualTo(expected);
    }

    /** Rewrites rows as they are, updates and deletes others, and refreshes or not. */
    private void change(Random random, Map<Integer, Doc> model, int n, Set<Integer> touched) throws Throwable
    {
        for (int i = random.nextInt(8); i >= 0; i--)
        {
            int k = random.nextInt(n);
            Doc doc = model.get(k);
            switch (random.nextInt(3))
            {
                case 0:
                    // the same text: its position does not change
                    if (doc != null)
                        write(k, doc.json());
                    break;
                case 1:
                    execute("DELETE FROM %s WHERE k = ?", k);
                    model.remove(k);
                    touched.add(k);
                    break;
                default:
                    Doc changed = Doc.random(random);
                    model.put(k, changed);
                    write(k, changed.json());
                    touched.add(k);
            }
        }
        if (random.nextBoolean())
            refresh();
        else
            applyWrites();
    }

    /** From the verb to the message of the answer, on the threads of the node. */
    @Test
    public void nodeAnswersTheMessages() throws Throwable
    {
        writeRows();
        BlockingQueue<Message<?>> sent = new LinkedBlockingQueue<>();
        MessagingService.instance().outboundSink.add((message, to) -> {
            if (message.verb() != Verb.JSON_INDEX_SEARCH_RSP && message.verb() != Verb.FAILURE_RSP)
                return true;
            sent.add(message);
            return false;
        });
        try
        {
            Message<SortRequest> request = received(Message.out(Verb.JSON_INDEX_SEARCH_REQ,
                                                                request(BY_AGE, null, null, 10, MIB)));
            Verb.JSON_INDEX_SEARCH_REQ.handler().doVerb((Message) request);
            Message<?> answer = received(sent.poll(1, TimeUnit.MINUTES));
            assertThat(answer.id()).isEqualTo(request.id());
            assertThat(keys((SortAnswer) answer.payload)).isEqualTo(allRows(AGE.thenComparing(TOKEN)).subList(0, 10));
            assertThat(((SortAnswer) answer.payload).bound).isNotNull();

            Message<SortRequest> unsorted = Message.out(Verb.JSON_INDEX_SEARCH_REQ,
                                                        request("{}", null, null, 10, MIB));
            Verb.JSON_INDEX_SEARCH_REQ.handler().doVerb((Message) unsorted);
            Message<?> failure = sent.poll(1, TimeUnit.MINUTES);
            assertThat(failure.verb()).isEqualTo(Verb.FAILURE_RSP);
            assertThat(failure.payload).isEqualTo(RequestFailureReason.INDEX_NOT_AVAILABLE);

            // of a search that has ended
            Verb.JSON_INDEX_CANCEL_REQ.handler().doVerb((Message) received(Message.out(Verb.JSON_INDEX_CANCEL_REQ,
                                                                                      request.payload.id)));
        }
        finally
        {
            MessagingService.instance().outboundSink.clear();
        }
    }

    // counts

    @Test
    public void matchesAreCounted() throws Throwable
    {
        writeRows();
        long even = IntStream.range(0, ROWS).filter(k -> age(k) != null && age(k) == 4).count();
        assertThat(count("{}")).isEqualTo(ROWS);
        assertThat(count("{\"filter\": {\"age\": 4}}")).isEqualTo(even).isPositive();
        assertThat(count("{\"filter\": {\"age\": {\"$in\": []}}}")).isZero();
        assertThat(count("{\"max_count\": 7}")).isEqualTo(7);
        assertThat(count("{\"max_count\": " + ROWS + '}')).isEqualTo(ROWS);
        assertThat(count("{\"max_count\": " + (ROWS + 1) + '}')).isEqualTo(ROWS);

        TokenIntervals half = TokenIntervals.of(0, Long.MAX_VALUE);
        long inHalf = IntStream.range(0, ROWS).filter(k -> token(k) >= 0).count();
        assertThat(answer(countRequest("{}", half, false, FBUtilities.nowInSeconds())).count).isEqualTo(inHalf);

        SortRequest waiting = countRequest("{\"refresh\": \"wait_for\"}");
        write(ROWS, document(ROWS));
        Outcome parked = start(waiting);
        runAll();
        assertThat(parked.calls).isZero();
        refresh();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> !started.isEmpty());
        runAll();
        assertThat(parked.answer.count).isEqualTo(ROWS + 1);
    }

    /** A row is gone from the count with the refresh that shows its deletion, and an expired one at once. */
    @Test
    public void deletedAndExpiredRowsAreNotCounted() throws Throwable
    {
        writeRows();
        execute("DELETE FROM %s WHERE k = 1");
        execute("DELETE doc FROM %s WHERE k = 2");
        assertThat(count("{}")).isEqualTo(ROWS);
        refresh();
        assertThat(count("{}")).isEqualTo(ROWS - 2);

        execute("INSERT INTO %s (k, doc) VALUES (3, ?) USING TTL 1000", document(3));
        refresh();
        long nowInSec = FBUtilities.nowInSeconds();
        assertThat(answer(countRequest("{}", TokenIntervals.ALL, false, nowInSec)).count).isEqualTo(ROWS - 2);
        assertThat(answer(countRequest("{}", TokenIntervals.ALL, false, nowInSec + 2000)).count).isEqualTo(ROWS - 3);
    }

    /** The rows of the documents that the index does not know are read, those only. */
    @Test
    public void documentsThatWereNotParsedAreReadToCount() throws Throwable
    {
        writeRows();
        write(ROWS, large(1));
        write(ROWS + 1, large(4));
        // it is not known to be valid before it is read
        write(ROWS + 2, large(4) + '}');
        refresh();
        checkCount("{\"filter\": {\"age\": 1000}}", 0, 3, 0);
        checkCount("{\"filter\": {\"age\": 4}}", rowsOfAge(4) + 1, 3, 0);
        checkCount("{}", ROWS + 2, 3, 0);
        checkCount("{\"filter\": {\"age\": {\"$in\": []}}}", 0, 0, 0);

        settings().max_recheck_bytes = new DataStorageSpec.LongBytesBound(1001);
        checkCount("{\"filter\": {\"age\": 1000}}", 0, 1, 2);
    }

    private static long rowsOfAge(int age)
    {
        return IntStream.range(0, ROWS).filter(k -> age(k) != null && age(k) == age).count();
    }

    /** What the index does not have of a document matters only to the filters that ask for it. */
    @Test
    public void documentsWithACutValueAreReadToCount() throws Throwable
    {
        writeRows();
        // the elements are indexed down to max_depth
        write(ROWS, "{\"n\": [\"x\", " + "[".repeat(40) + "]".repeat(40) + "], \"age\": 4}");
        refresh();
        checkCount("{\"filter\": {\"age\": 4}}", rowsOfAge(4) + 1, 0, 0);
        checkCount("{}", ROWS + 1, 0, 0);
        checkCount("{\"filter\": {\"n\": \"x\"}}", 1, 0, 0);
        checkCount("{\"filter\": {\"n\": {\"$ne\": \"x\"}}}", ROWS, 0, 0);
        checkCount("{\"filter\": {\"n\": \"y\"}}", 0, 1, 0);
        checkCount("{\"filter\": {\"n\": {\"$ne\": \"y\"}}}", ROWS + 1, 1, 0);
        checkCount("{\"filter\": {\"$or\": [{\"n\": \"y\"}, {\"age\": 4}]}}", rowsOfAge(4) + 1, 0, 0);
        checkCount("{\"filter\": {\"n\": \"y\", \"age\": 5}}", 0, 0, 0);
    }

    /** A sort gives the documents that only their rows decide on, and says how many there are once it is continued. */
    @Test
    public void sortSaysHowManyDocumentsTheIndexCannotDecideOn() throws Throwable
    {
        writeRows();
        String start = "s".repeat(100);
        for (int k = 0; k < 5; k++)
            write(ROWS + k, "{\"s\": \"" + start + k + "\"}");
        write(ROWS + 5, large(1));
        refresh();
        String expression = "{\"filter\": {\"s\": \"" + start + "0\"}, \"sort\": {\"age\": 1}}";
        SortAnswer first = answer(request(expression, null, null, 1, Long.MAX_VALUE));
        assertThat(first.entries).hasSize(1);
        assertThat(first.notes).isEmpty();
        SortAnswer second = answer(request(expression, null, first.bound, 10, Long.MAX_VALUE));
        assertThat(second.entries).hasSize(4);
        assertThat(second.notes).isEqualTo(Map.of(UNDECIDED_DOCUMENTS, 5L));

        String decided = "{\"filter\": {\"name\": \"n1\"}, \"sort\": {\"age\": 1}}";
        first = answer(request(decided, null, null, 1, Long.MAX_VALUE));
        assertThat(answer(request(decided, null, first.bound, 10, Long.MAX_VALUE)).notes).isEmpty();
    }

    /** The index has their first bytes: only the rows with those of the string in the filter are read. */
    @Test
    public void rowsWithLongStringsAreReadToCount() throws Throwable
    {
        writeRows();
        String start = "s".repeat(100);
        write(ROWS, "{\"s\": \"" + start + "a\"}");
        write(ROWS + 1, "{\"s\": [\"" + start + "b\", \"short\"]}");
        write(ROWS + 2, "{\"s\": \"" + start + "c\", \"other\": \"" + start + "a\"}");
        write(ROWS + 3, "{\"s\": \"t" + start + "\"}");
        write(ROWS + 4, "{\"s\": \"short\"}");
        refresh();
        checkCount("{\"filter\": {\"s\": \"" + start + "a\"}}", 1, 3, 0);
        checkCount("{\"filter\": {\"s\": {\"$ne\": \"" + start + "a\"}}}", ROWS + 4, 3, 0);
        checkCount("{\"filter\": {\"s\": {\"$in\": [\"" + start + "a\", \"short\"]}}}", 3, 2, 0);
        checkCount("{\"filter\": {\"s\": {\"$nin\": [\"" + start + "a\", \"short\"]}}}", ROWS + 2, 2, 0);
        checkCount("{\"filter\": {\"s\": {\"$all\": [\"" + start + "b\", \"short\"]}}}", 1, 1, 0);
        checkCount("{\"filter\": {\"$not\": {\"s\": {\"$all\": [\"" + start + "a\", \"short\"]}}}}", ROWS + 5, 1, 0);
        checkCount("{\"filter\": {\"s\": {\"$gt\": \"" + start + "a\"}}}", 2, 2, 0);
        checkCount("{\"filter\": {\"s\": {\"$lte\": \"" + start + "a\"}}}", 2, 2, 0);
        // the filter is decided by something else, or by the first bytes
        checkCount("{\"filter\": {\"s\": \"" + start + "a\", \"age\": 4}}", 0, 0, 0);
        checkCount("{\"filter\": {\"s\": {\"$gt\": \"s\"}}}", 4, 0, 0);
        checkCount("{\"filter\": {\"s\": \"" + "s".repeat(99) + "\"}}", 0, 0, 0);

        settings().max_recheck_rows = 1;
        checkCount("{\"filter\": {\"s\": {\"$gte\": \"" + start + "\"}}}", 3, 1, 1);
    }

    /** Whatever the document was, the row tells. */
    @Test
    public void rowsOfPlaceholdersAreReadToCount() throws Throwable
    {
        writeRows();
        List<Integer> placeholders = allRows(TOKEN).subList(0, 60);
        long matching = placeholders.stream().filter(k -> age(k) != null && age(k) == 4).count();
        assertThat(matching).isPositive();
        int expiring = placeholders.stream().filter(k -> age(k) != null && age(k) == 4).findFirst().orElseThrow();
        int deleted = placeholders.stream().filter(k -> age(k) != null && age(k) == 5).findFirst().orElseThrow();
        execute("INSERT INTO %s (k, doc) VALUES (?, ?) USING TTL 1000", expiring, document(expiring));
        execute("DELETE FROM %s WHERE k = ?", deleted);
        refresh();
        assertThat(count("{}")).isEqualTo(ROWS - 1);
        replaceByPlaceholders(placeholders);

        checkCount("{\"filter\": {\"age\": 1000}}", 0, 60, 0);
        checkCount("{\"filter\": {\"age\": 4}}", rowsOfAge(4), 60, 0);
        checkCount("{\"filter\": {\"age\": 5}}", rowsOfAge(5) - 1, 60, 0);
        checkCount("{}", ROWS - 1, 60, 0);
        checkCount(countRequest("{\"filter\": {\"age\": 4}}", TokenIntervals.ALL, false,
                                FBUtilities.nowInSeconds() + 2000), rowsOfAge(4) - 1, 60, 0);
        TokenIntervals others = TokenIntervals.of(token(placeholders.get(59)) + 1, Long.MAX_VALUE);
        checkCount(countRequest("{}", others, false, FBUtilities.nowInSeconds()), ROWS - 60, 0, 0);
        // another replica counts the others
        TokenIntervals last = TokenIntervals.of(token(placeholders.get(30)), Long.MAX_VALUE);
        checkCount(countRequest("{}", last, false, FBUtilities.nowInSeconds()), ROWS - 30, 30, 0);
        TokenIntervals first = TokenIntervals.of(Long.MIN_VALUE, token(placeholders.get(9)));
        checkCount(countRequest("{}", first, false, FBUtilities.nowInSeconds()), 10, 10, 0);
    }

    /** They are counted in the proportion of the rows that were read, and the answer says how many they are. */
    @Test
    public void tooManyPlaceholdersToCount() throws Throwable
    {
        writeRows();
        replaceByPlaceholders(allRows(TOKEN));
        checkCount("{}", ROWS, ROWS, 0);
        settings().max_recheck_rows = 40;
        checkCount("{}", ROWS, 40, ROWS - 40);
        assertThat(estimatedMatches("{}")).isEqualTo(ROWS - 40);
        assertThat(estimatedMatches("{\"max_count\": 50}")).isEqualTo(10);
        checkCount("{\"filter\": {\"age\": 1000}}", 0, 40, ROWS - 40);
        assertThat(estimatedMatches("{\"filter\": {\"age\": 1000}}")).isZero();
        long sample = allRows(TOKEN).subList(0, 40).stream().filter(k -> age(k) != null && age(k) < 5).count();
        assertThat(sample).isBetween(5L, 35L);
        checkCount("{\"filter\": {\"age\": {\"$lt\": 5}}}", sample * (ROWS / 40), 40, ROWS - 40);
        settings().max_recheck_rows = 0;
        checkCount("{}", 0, 0, ROWS);
    }

    /** Nothing more is read once the maximum is reached, and what is left does not matter then. */
    @Test
    public void maximumOfACountWithPlaceholders() throws Throwable
    {
        writeRows();
        replaceByPlaceholders(allRows(TOKEN).subList(0, 60));
        settings().max_recheck_rows = 10;
        checkCount("{\"max_count\": 7}", 7, 0, 0);
        checkCount("{\"max_count\": " + (ROWS - 60 + 3) + '}', ROWS - 60 + 3, 3, 0);
        checkCount("{\"max_count\": " + (ROWS - 60 + 10) + '}', ROWS - 60 + 10, 10, 0);
        checkCount("{\"max_count\": " + (ROWS - 60 + 11) + '}', ROWS - 60 + 11, 10, 50);
    }

    @Test
    public void tokensThatAreNotCountedAreReported() throws Throwable
    {
        writeRows();
        flush();
        TokenIntervals lacking = TokenIntervals.of(0, 1L << 62);
        long counted = IntStream.range(0, ROWS).filter(k -> !lacking.contains(token(k))).count();
        UnbuiltRanges unbuilt = index.lifecycle().shards().reported();
        unbuilt.set(lacking, TokenIntervals.NONE);
        SortAnswer answer = answer(countRequest("{}"));
        assertThat(answer.count).isEqualTo(counted).isLessThan(ROWS);
        checkReport(answer.excluded, lacking, NOT_INDEXED, ALL_QUERIES);
        unbuilt.set(TokenIntervals.NONE, TokenIntervals.NONE);

        unbuilt.set(TokenIntervals.NONE, lacking);
        answer = answer(countRequest("{}"));
        assertThat(answer.count).isEqualTo(counted);
        checkReport(answer.excluded, lacking, INCOMPLETE, ALL_QUERIES);
        answer = answer(countRequest("{}", TokenIntervals.ALL, true, FBUtilities.nowInSeconds()));
        assertThat(answer.count).isEqualTo(ROWS);
        assertThat(answer.excluded).isEmpty();
        checkReport(answer.incomplete, lacking, INCOMPLETE, ALL_QUERIES);
        unbuilt.set(TokenIntervals.NONE, TokenIntervals.NONE);
        assertThat(count("{}")).isEqualTo(ROWS);

        getCurrentColumnFamilyStore().indexManager.reportIndexBuilding(index);
        assertThat(failure(countRequest("{}"))).isEqualTo(RequestFailureReason.INDEX_BUILD_IN_PROGRESS);
        getCurrentColumnFamilyStore().indexManager.reportIndexBuilt(index);
    }

    /** They wait longer than search_queue_timeout, and one that is cancelled leaves its place. */
    @Test
    public void countsRunOneAfterTheOther() throws Throwable
    {
        writeRows();
        settings().search_queue_timeout = new DurationSpec.LongMillisecondsBound("1ms");
        int maxQueued = settings().aggregation_max_queued;
        settings().aggregation_max_queued = 2;
        try
        {
            Outcome running = start(countRequest("{}"));
            // its first task finds that it can run, the next one prepares it again
            started.poll().run();
            SortRequest cancelled = countRequest("{}");
            Outcome cancelledOutcome = start(cancelled);
            Outcome second = start(countRequest("{}"));
            Outcome refused = start(countRequest("{}"));
            Runnable preparation = started.poll();
            for (int i = 0; i < 3; i++)
                started.poll().run();
            assertThat(started).isEmpty();
            assertThat(refused.failure).isEqualTo(RequestFailureReason.INDEX_OVERLOADED);
            // a sort does not wait for them
            assertThat(answer(request("{\"sort\": {\"_id\": 1}}", null, null, 10, MIB)).entries).hasSize(10);
            searches.cancel(cancelled.id);
            Outcome third = start(countRequest("{}"));
            runAll();
            assertThat(List.of(running.calls, second.calls, third.calls, cancelledOutcome.calls)).containsOnly(0);

            preparation.run();
            runAll();
            for (Outcome outcome : List.of(running, second, third))
                assertThat(outcome.answer.count).isEqualTo(ROWS);
            assertThat(cancelledOutcome.calls).isZero();
        }
        finally
        {
            settings().aggregation_max_queued = maxQueued;
        }
    }

    /** It runs only in a place that is free, and takes none in the queue. */
    @Test
    public void countThatMayNotWait() throws Throwable
    {
        writeRows();
        assertThat(answer(copyOfCount()).count).isEqualTo(ROWS);
        Outcome running = start(countRequest("{}"));
        started.poll().run();
        Runnable preparation = started.poll();
        assertThat(failure(copyOfCount())).isEqualTo(RequestFailureReason.INDEX_OVERLOADED);
        preparation.run();
        runAll();
        assertThat(running.answer.count).isEqualTo(ROWS);
        assertThat(answer(copyOfCount()).count).isEqualTo(ROWS);
    }

    /** Its coordinator can be gone: it does not keep a place for ever. */
    @Test
    public void countThatWaitsEndsAtItsDeadline() throws Throwable
    {
        writeRows();
        Outcome running = start(countRequest("{}"));
        started.poll().run();
        Runnable preparation = started.poll();
        Outcome waiting = start(countRequest("{}"), approxTime.now() + TimeUnit.MILLISECONDS.toNanos(200));
        while (!started.isEmpty())
            started.poll().run();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> searches.size() == 1);
        preparation.run();
        runAll();
        assertThat(running.answer.count).isEqualTo(ROWS);
        assertThat(waiting.calls).isZero();
    }

    /** The node learns of its hints while the count waits for another one. */
    @Test
    public void countThatWaitsWhenTheNodeStartsToAwaitHints() throws Throwable
    {
        writeRows();
        Outcome running = start(countRequest("{}"));
        started.poll().run();
        Runnable preparation = started.poll();
        Outcome waiting = start(countRequest("{}"));
        runAll();
        assertThat(waiting.calls).isZero();
        awaitsHints = true;
        preparation.run();
        runAll();
        assertThat(running.calls).isEqualTo(1);
        checkReport(waiting.answer.excluded, TokenIntervals.ALL, AWAITS_HINTS, ALL_QUERIES);
    }

    // messages

    @SuppressWarnings("unchecked")
    private static <T> Message<T> received(Message<?> message) throws IOException
    {
        int version = MessagingService.current_version;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            Message.serializer.serialize((Message<T>) message, out, version);
            assertThat(out.getLength()).isEqualTo(message.serializedSize(version));
            return Message.serializer.deserialize(new DataInputBuffer(out.toByteArray()),
                                                  FBUtilities.getBroadcastAddressAndPort(), version);
        }
    }

    @Test
    public void messagesAreReadAsWritten() throws IOException
    {
        SortPosition position = new SortPosition(List.of(Bytes.wrap((byte) 1), Bytes.wrap(new byte[300])), -5,
                                                 Bytes.wrap((byte) 2, (byte) 3));
        SortPosition before = SortPosition.beforeToken(List.of(Bytes.wrap((byte) 1)), Long.MIN_VALUE);
        TokenIntervals tokens = TokenIntervals.of(List.of(new TokenIntervals.Interval(Long.MIN_VALUE, -1),
                                                          new TokenIntervals.Interval(1, Long.MAX_VALUE)));
        SortRequest request = new SortRequest(TimeUUID.Generator.nextTimeUUID(), TableId.generate(),
                                              ByteBufferUtil.bytes("expression"), tokens, before, position, 10,
                                              MIB, true, 77, 1_000_000);
        SortRequest read = (SortRequest) received(Message.out(Verb.JSON_INDEX_SEARCH_REQ, request)).payload;
        assertThat(read).usingRecursiveComparison().isEqualTo(request);

        List<SortAnswer.Report> excluded = List.of(new SortAnswer.Report(tokens, NOT_OWNED, ALL_QUERIES),
                                                   new SortAnswer.Report(tokens, NOT_INDEXED, ALL_QUERIES));
        List<SortAnswer.Report> incomplete = List.of(new SortAnswer.Report(tokens, INCOMPLETE, SORTS_BY_PATH));
        SortRequest count = SortRequest.count(TimeUUID.Generator.nextTimeUUID(), TableId.generate(),
                                              ByteBufferUtil.bytes("expression"), tokens, true, 77, 1_000_000, false);
        read = (SortRequest) received(Message.out(Verb.JSON_INDEX_SEARCH_REQ, count)).payload;
        assertThat(read).usingRecursiveComparison().isEqualTo(count);

        for (SortAnswer answer : List.of(new SortAnswer(1L << 40, excluded, incomplete,
                                                        Map.of(UNDECIDED_DOCUMENTS, 1L << 33),
                                                        SortAnswer.Counters.NONE),
                                         new SortAnswer(List.of(new SortAnswer.Entry(before, false),
                                                                new SortAnswer.Entry(position, true)), position,
                                                        excluded, incomplete, Map.of(UNSORTED_DOCUMENTS_LEFT_OUT, 300L),
                                                        new SortAnswer.Counters(1, 200, 3, 4_000_000_000L, 5)),
                                         new SortAnswer(List.of(), null, List.of(), List.of(), Map.of(),
                                                        SortAnswer.Counters.NONE)))
        {
            Message<?> message = Message.out(Verb.JSON_INDEX_SEARCH_REQ, request).responseWith(answer);
            assertThat(received(message).payload).usingRecursiveComparison().isEqualTo(answer);
        }
    }

    @Test
    public void unknownLayoutIsRefused()
    {
        DataInputBuffer in = new DataInputBuffer(new byte[]{ 2 });
        assertThatThrownBy(() -> SortRequest.serializer.deserialize(in, MessagingService.current_version))
        .isInstanceOf(IncompatibleSchemaException.class);
    }

    @Test
    public void unknownReasonIsRefused() throws IOException
    {
        SortAnswer answer = new SortAnswer(List.of(), null,
                                           List.of(new SortAnswer.Report(TokenIntervals.NONE, NOT_OWNED, ALL_QUERIES)),
                                           List.of(), Map.of(), SortAnswer.Counters.NONE);
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            SortAnswer.serializer.serialize(answer, out, MessagingService.current_version);
            byte[] bytes = out.toByteArray();
            // version, entries, bound, reports, tokens, reason
            assertThat(bytes[5]).isEqualTo((byte) NOT_OWNED.ordinal());
            bytes[5] = 100;
            assertThatThrownBy(() -> SortAnswer.serializer.deserialize(new DataInputBuffer(bytes),
                                                                       MessagingService.current_version))
            .isInstanceOf(IOException.class)
            .hasMessageContaining("unknown value 100");
        }
    }

    /** Before anything is allocated for it. */
    @Test
    public void lengthOverTheLimitIsRefused() throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeByte(SortMessages.VERSION);
            TimeUUID.Generator.nextTimeUUID().serialize(out);
            TableId.generate().serialize(out);
            out.writeByte(SortRequest.Kind.COUNT.ordinal());
            out.writeUnsignedVInt32(Integer.MAX_VALUE);
            DataInputBuffer in = new DataInputBuffer(out.toByteArray());
            assertThatThrownBy(() -> SortRequest.serializer.deserialize(in, MessagingService.current_version))
            .isInstanceOf(IOException.class)
            .hasMessageContaining("over");
        }
    }

    /** Random messages: read as written, and of the size announced. */
    @Test
    public void randomMessagesAreReadAsWritten() throws Throwable
    {
        Random random = new Random(1);
        for (int i = 0; i < 2000; i++)
        {
            SortRequest request = new SortRequest(TimeUUID.Generator.nextTimeUUID(), TableId.generate(),
                                                  ByteBuffer.wrap(bytes(random, 200)), tokens(random),
                                                  random.nextBoolean() ? null : position(random),
                                                  random.nextBoolean() ? null : position(random),
                                                  1 + random.nextInt(Integer.MAX_VALUE), 1 + (random.nextLong() >>> 1),
                                                  random.nextBoolean(), number(random), number(random));
            Message<SortRequest> message = Message.out(Verb.JSON_INDEX_SEARCH_REQ, request);
            assertThat(received(message).payload).usingRecursiveComparison().isEqualTo(request);
            List<SortAnswer.Entry> entries = new ArrayList<>();
            for (int e = random.nextInt(5); e > 0; e--)
                entries.add(random.nextInt(3) == 0
                            ? SortAnswer.Entry.scored(position(random), random.nextBoolean())
                            : new SortAnswer.Entry(position(random), random.nextBoolean()));
            Map<SortAnswer.Note, Long> notes = random.nextBoolean()
                                               ? Map.of()
                                               : Map.of(UNSORTED_DOCUMENTS_LEFT_OUT, number(random));
            SortAnswer answer = new SortAnswer(entries, random.nextBoolean() ? null : position(random),
                                               reports(random), reports(random), notes,
                                               new SortAnswer.Counters(random.nextInt(Integer.MAX_VALUE),
                                                                       number(random), number(random),
                                                                       number(random), number(random)));
            assertThat(received(message.responseWith(answer)).payload).usingRecursiveComparison().isEqualTo(answer);
        }
    }

    /** Of any size, not negative. */
    private static long number(Random random)
    {
        return random.nextLong() >>> random.nextInt(63) >>> 1;
    }

    private static List<SortAnswer.Report> reports(Random random)
    {
        List<SortAnswer.Report> reports = new ArrayList<>();
        for (int r = random.nextInt(3); r > 0; r--)
            reports.add(new SortAnswer.Report(tokens(random),
                                              SortAnswer.Reason.values()[random.nextInt(4)],
                                              SortAnswer.Scope.values()[random.nextInt(2)]));
        return reports;
    }

    private static byte[] bytes(Random random, int max)
    {
        byte[] bytes = new byte[random.nextInt(max)];
        random.nextBytes(bytes);
        return bytes;
    }

    private static SortPosition position(Random random)
    {
        List<Bytes> keys = new ArrayList<>();
        for (int i = random.nextInt(4); i >= 0; i--)
            keys.add(Bytes.wrap(bytes(random, 300)));
        return new SortPosition(keys, random.nextLong(), Bytes.wrap(bytes(random, 100)));
    }

    private static TokenIntervals tokens(Random random)
    {
        List<TokenIntervals.Interval> intervals = new ArrayList<>();
        for (int i = random.nextInt(4); i > 0; i--)
        {
            long a = random.nextLong();
            long b = random.nextLong();
            intervals.add(new TokenIntervals.Interval(Math.min(a, b), Math.max(a, b)));
        }
        return TokenIntervals.of(intervals);
    }
}
